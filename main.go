package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"sort"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	"github.com/hashicorp/go-version"
	"github.com/xuri/excelize/v2"
	"gopkg.in/yaml.v3"
)

// Config represents the structure of config.yaml
type Config struct {
	AWS struct {
		Profile string `yaml:"profile"`
		Region  string `yaml:"region"`
	} `yaml:"aws"`
	SSM struct {
		Prefixes []string `yaml:"prefixes"`
	} `yaml:"ssm"`
	EC2 struct {
		Filters        []FilterConfig `yaml:"filters"`
		ExcludeFilters []FilterConfig `yaml:"exclude_filters"`
	} `yaml:"ec2"`
}

type FilterConfig struct {
	Name   string   `yaml:"name"`
	Values []string `yaml:"values"`
}

// AmiData holds information about a specific Golden AMI
type AmiData struct {
	Category string
	Version  string
	IsLatest bool
	AmiID    string
}

// InstanceResult holds the data for a single row in the report
type InstanceResult struct {
	InstanceName   string
	InstanceID     string
	PrivateIP      string
	CurrentAMIID   string
	Category       string
	CurrentVersion string
	LatestVersion  string
	Status         string
}

func main() {
	// 1. Load Configuration
	cfgData, err := os.ReadFile("config.yaml")
	if err != nil {
		log.Fatalf("Error reading config.yaml: %v", err)
	}

	var appConfig Config
	if err := yaml.Unmarshal(cfgData, &appConfig); err != nil {
		log.Fatalf("Error parsing config.yaml: %v", err)
	}

	// 2. Initialize AWS Session
	ctx := context.TODO()
	awsCfg, err := config.LoadDefaultConfig(ctx,
		config.WithSharedConfigProfile(appConfig.AWS.Profile),
		config.WithRegion(appConfig.AWS.Region),
	)
	if err != nil {
		log.Fatalf("Error loading AWS config: %v", err)
	}

	ssmClient := ssm.NewFromConfig(awsCfg)
	ec2Client := ec2.NewFromConfig(awsCfg)

	// 3. Concurrency Setup (Phase A & B)
	var wg sync.WaitGroup

	// Shared Data Structures
	amiTruthMap := make(map[string]AmiData)
	var amiMutex sync.Mutex

	var instances []types.Instance
	var instanceErr error
	// amiErr removed

	// Phase A: Fetch SSM Parameters
	wg.Add(1)
	go func() {
		defer wg.Done()
		fmt.Println("Starting Phase A: Fetching SSM Parameters...")

		// Map of Category -> List of versions (to find the latest later)
		type RawAMI struct {
			Category string
			Version  *version.Version
			RawVer   string
			AmiID    string
			Path     string
		}
		var rawAMIs []RawAMI
		var rawMutex sync.Mutex

		var ssmWg sync.WaitGroup

		for _, prefix := range appConfig.SSM.Prefixes {
			ssmWg.Add(1)
			go func(p string) {
				defer ssmWg.Done()

				paginator := ssm.NewGetParametersByPathPaginator(ssmClient, &ssm.GetParametersByPathInput{
					Path:           aws.String(p),
					Recursive:      aws.Bool(true),
					WithDecryption: aws.Bool(false),
				})

				for paginator.HasMorePages() {
					page, err := paginator.NextPage(ctx)
					if err != nil {
						log.Printf("Error fetching SSM path %s: %v", p, err)
						return
					}

					for _, param := range page.Parameters {
						// Refactor 1 & 2: AWS Safe Accessors & Robust Parsing
						name := aws.ToString(param.Name)
						val := aws.ToString(param.Value)

						// 1. Remove the configured prefix to get the relative path
						// Ensure 'p' is the current prefix from the config loop
						relativePath := strings.TrimPrefix(name, p)
						relativePath = strings.TrimPrefix(relativePath, "/")

						parts := strings.Split(relativePath, "/")

						// Validation: We need at least "Category/Version"
						if len(parts) < 2 {
							continue
						}

						// 2. The Version is ALWAYS the last segment
						verStr := parts[len(parts)-1]

						// 3. The Category is EVERYTHING before the version
						// This handles cases like "eks/1.30" vs "ecs" correctly
						category := strings.Join(parts[:len(parts)-1], "/")

						// 4. Validate SemVer
						v, err := version.NewVersion(verStr)
						if err != nil {
							continue // Skip non-version parameters
						}

						rawMutex.Lock()
						rawAMIs = append(rawAMIs, RawAMI{
							Category: category,
							Version:  v,
							RawVer:   verStr,
							AmiID:    val,
							Path:     name,
						})
						rawMutex.Unlock()
					}
				}
			}(prefix)
		}
		ssmWg.Wait()

		// Now process Raw AMIs to determine "IsLatest"
		// Group by Category
		grouped := make(map[string][]RawAMI)
		for _, r := range rawAMIs {
			grouped[r.Category] = append(grouped[r.Category], r)
		}

		amiMutex.Lock()
		defer amiMutex.Unlock()

		for cat, amis := range grouped {
			// Sort descriptors by version descending
			sort.Slice(amis, func(i, j int) bool {
				return amis[i].Version.GreaterThan(amis[j].Version)
			})

			// Greatest version is at index 0
			// Mark all in map
			for i, r := range amis {
				isLatest := (i == 0)
				amiTruthMap[r.AmiID] = AmiData{
					Category: cat,
					Version:  r.RawVer,
					IsLatest: isLatest,
					AmiID:    r.AmiID,
				}
			}
		}
		fmt.Printf("Phase A Complete. Loaded %d unique AMIs across %d categories.\n", len(amiTruthMap), len(grouped))
	}()

	// Phase B: Fetch EC2 Instances
	wg.Add(1)
	go func() {
		defer wg.Done()
		fmt.Println("Starting Phase B: Fetching EC2 Instances...")

		var ec2Filters []types.Filter
		for _, f := range appConfig.EC2.Filters {
			ec2Filters = append(ec2Filters, types.Filter{
				Name:   aws.String(f.Name),
				Values: f.Values,
			})
		}

		paginator := ec2.NewDescribeInstancesPaginator(ec2Client, &ec2.DescribeInstancesInput{
			Filters: ec2Filters,
		})

		for paginator.HasMorePages() {
			page, err := paginator.NextPage(ctx)
			if err != nil {
				instanceErr = err
				return
			}

			for _, reservation := range page.Reservations {
				instances = append(instances, reservation.Instances...)
			}
		}
		fmt.Printf("Phase B Complete. Found %d instances.\n", len(instances))
	}()

	wg.Wait()

	if instanceErr != nil {
		log.Fatalf("Critical error fetching instances: %v", instanceErr)
	}
	if len(amiTruthMap) == 0 {
		log.Println("Warning: No AMIs found in SSM. All instances will likely be 'Unknown'.")
	}

	// Phase C: Audit & Report
	fmt.Println("Starting Phase C: Auditing & Generating Report...")

	var results []InstanceResult

	for _, inst := range instances {
		// Refactor 1: AWS Safe Accessors
		instanceID := aws.ToString(inst.InstanceId)

		// Refactor 3: Negative Filtering (Client-Side)
		shouldSkip := false
		for _, ef := range appConfig.EC2.ExcludeFilters {
			// Handle tag matching: "tag:Key"
			if strings.HasPrefix(ef.Name, "tag:") {
				tagKey := strings.TrimPrefix(ef.Name, "tag:")

				// Check if instance has this tag and if its value is in the excluded list
				for _, t := range inst.Tags {
					if aws.ToString(t.Key) == tagKey {
						tagVal := aws.ToString(t.Value)
						for _, badVal := range ef.Values {
							if tagVal == badVal {
								shouldSkip = true
								break
							}
						}
					}
					if shouldSkip {
						break
					}
				}
			}
			if shouldSkip {
				break
			}
		}

		if shouldSkip {
			continue
		}

		imageId := aws.ToString(inst.ImageId)

		// Get Name tag using safe logic
		name := ""
		for _, t := range inst.Tags {
			if aws.ToString(t.Key) == "Name" {
				name = aws.ToString(t.Value)
				break
			}
		}

		privateIp := ""
		if inst.PrivateIpAddress != nil {
			privateIp = aws.ToString(inst.PrivateIpAddress)
		}

		// Audit
		data, exists := amiTruthMap[imageId]

		status := "UNKNOWN"
		category := "Unknown"
		currentVer := ""
		latestVer := ""

		if exists {
			category = data.Category
			currentVer = data.Version

			if data.IsLatest {
				status = "COMPLIANT"
				latestVer = data.Version // It is the latest
			} else {
				status = "OUTDATED"
			}
		}

		results = append(results, InstanceResult{
			InstanceName:   name,
			InstanceID:     instanceID,
			PrivateIP:      privateIp,
			CurrentAMIID:   imageId,
			Category:       category,
			CurrentVersion: currentVer,
			LatestVersion:  latestVer, // Will fill in loop below
			Status:         status,
		})
	}

	// Helper to find latest version string for a category
	catLatest := make(map[string]string)
	for _, data := range amiTruthMap {
		if data.IsLatest {
			catLatest[data.Category] = data.Version
		}
	}

	// Backfill LatestVersion for OUTDATED items
	for i := range results {
		if results[i].Status == "OUTDATED" {
			if ver, ok := catLatest[results[i].Category]; ok {
				results[i].LatestVersion = ver
			}
		}
	}

	// 5. Output Generation
	f := excelize.NewFile()
	sheet := "Compliance Report"
	f.SetSheetName("Sheet1", sheet)

	headers := []string{"Instance Name", "Instance ID", "Private IP", "Current AMI ID", "Detected Category", "Current Version", "Latest Available Version", "Status"}

	// Write Header
	for i, h := range headers {
		cell, _ := excelize.CoordinatesToCellName(i+1, 1)
		f.SetCellValue(sheet, cell, h)
	}

	// Write Data
	for i, r := range results {
		row := i + 2
		f.SetCellValue(sheet, fmt.Sprintf("A%d", row), r.InstanceName)
		f.SetCellValue(sheet, fmt.Sprintf("B%d", row), r.InstanceID)
		f.SetCellValue(sheet, fmt.Sprintf("C%d", row), r.PrivateIP)
		f.SetCellValue(sheet, fmt.Sprintf("D%d", row), r.CurrentAMIID)
		f.SetCellValue(sheet, fmt.Sprintf("E%d", row), r.Category)
		f.SetCellValue(sheet, fmt.Sprintf("F%d", row), r.CurrentVersion)
		f.SetCellValue(sheet, fmt.Sprintf("G%d", row), r.LatestVersion)
		f.SetCellValue(sheet, fmt.Sprintf("H%d", row), r.Status)
	}

	// 6. Output Generation - Sheet 2: AMI Reference
	refSheet := "AMI Reference"
	f.NewSheet(refSheet)

	// Extract all AMIs
	var allAmis []AmiData
	for _, d := range amiTruthMap {
		allAmis = append(allAmis, d)
	}

	// Sort: Category ASC, Version DESC
	sort.Slice(allAmis, func(i, j int) bool {
		if allAmis[i].Category != allAmis[j].Category {
			return allAmis[i].Category < allAmis[j].Category
		}
		// Category is same, compare Version DESC
		// We re-parse here. In a larger app, we might cache the *version.Version in the struct.
		v1, err1 := version.NewVersion(allAmis[i].Version)
		v2, err2 := version.NewVersion(allAmis[j].Version)

		// Simple fallback if parsing fails (shouldn't happen given Phase A logic)
		if err1 != nil || err2 != nil {
			return allAmis[i].Version > allAmis[j].Version
		}
		return v1.GreaterThan(v2)
	})

	refHeaders := []string{"Category", "Version", "AMI ID", "Is Latest"}
	for i, h := range refHeaders {
		cell, _ := excelize.CoordinatesToCellName(i+1, 1)
		f.SetCellValue(refSheet, cell, h)
	}

	for i, ami := range allAmis {
		row := i + 2
		f.SetCellValue(refSheet, fmt.Sprintf("A%d", row), ami.Category)
		f.SetCellValue(refSheet, fmt.Sprintf("B%d", row), ami.Version)
		f.SetCellValue(refSheet, fmt.Sprintf("C%d", row), ami.AmiID)
		f.SetCellValue(refSheet, fmt.Sprintf("D%d", row), ami.IsLatest)
	}

	fileName := "compliance_report.xlsx"
	if err := f.SaveAs(fileName); err != nil {
		log.Fatalf("Error saving Excel file: %v", err)
	}

	fmt.Printf("Successfully generated %s with %d rows.\n", fileName, len(results))
}
