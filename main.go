package main

import (
	"fmt"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"syscall"
)

// Hypercell Data directory structure
// Contains 14-digit number followed by _ underscores and extra information
// Example: 20230101123045_bioe_run_master
// This go script will ensure backups of experiments are placed in the Hard Drives /data/d* directories
// We will write to a db containing the following information in tables
type Experiment struct {
	gorm.Model
	Name         string `gorm:"uniqueIndex"`
	BackupExists bool   `gorm:"default:false"`
	BackupPath   string `gorm:"default:''"`
	DiskSpace    int64  `gorm:"default:0"` // in MB
}

func (e *Experiment) BeforeCreate(tx *gorm.DB) (err error) {
	// Ensure Name follows the 14-digit format
	if len(e.Name) < 15 {
		return fmt.Errorf("experiment name must be at least 15 characters long")
	}
	// Additional validation can be added here
	return nil
}

func (e *Experiment) AfterCreate(tx *gorm.DB) (err error) {
	// Log creation or perform additional actions
	fmt.Printf("Experiment %s created with ID %d\n", e.Name, e.ID)
	return nil
}

func (e *Experiment) AfterUpdate(tx *gorm.DB) (err error) {
	// Log update or perform additional actions
	fmt.Printf("Experiment %s updated\n", e.Name)
	return nil
}

func (e *Experiment) AfterDelete(tx *gorm.DB) (err error) {
	// Log deletion or perform cleanup
	fmt.Printf("Experiment %s deleted\n", e.Name)
	return nil
}

func isExperimentDir(name string) bool {
	// Check if the directory name matches the 14-digit pattern
	if len(name) < 15 {
		return false
	}
	for i := 0; i < 14; i++ {
		if name[i] < '0' || name[i] > '9' {
			return false
		}
	}
	if name[14] != '_' {
		return false
	}
	return true
}

func copyDir(src, dst string) error {
	return filepath.Walk(src, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return nil
		}

		relPath, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		targetPath := filepath.Join(dst, relPath)

		if info.IsDir() {
			return os.MkdirAll(targetPath, info.Mode())
		} else {
			return copyFile(path, targetPath)
		}
	})
}

func copyFile(srcFile, dst string) error {
	src, err := os.Open(srcFile)
	if err != nil {
		return err
	}
	defer src.Close()

	dstFile, err := os.Create(dst)
	if err != nil {
		return err
	}
	defer dstFile.Close()

	_, err = io.Copy(dstFile, src)
	if err != nil {
		return err
	}

	// Preserver permissions
	info, err := os.Stat(srcFile)
	if err != nil {
		return err
	}
	return os.Chmod(dst, info.Mode())
}

func scanForExperiments(dataPath string) ([]string, error) {
	// Walk through a directory and find all experiment directories
	var wg sync.WaitGroup
	sem := make(chan struct{}, 10) // Limit to 10 concurrent goroutines

	var backupDirs []string
	var mu sync.Mutex

	// Maximum depth of 3 to search
	maxDepth := 3

	var scanDir func(path string, depth int)
	scanDir = func(path string, depth int) {
		defer wg.Done()
		if depth > maxDepth {
			return
		}
		sem <- struct{}{}        // acquire slot
		defer func() { <-sem }() // release slot

		// List directories in the current path
		dirs, err := os.ReadDir(path)
		if err != nil {
			fmt.Printf("Error reading directory %s: %v\n", path, err)
			return
		}

		for _, dir := range dirs {
			if dir.IsDir() {
				dirPath := filepath.Join(path, dir.Name())
				if isExperimentDir(dir.Name()) {
					mu.Lock()
					backupDirs = append(backupDirs, dirPath)
					mu.Unlock()
				}
				wg.Add(1)
				go scanDir(dirPath, depth+1)
			}
		}
	}

	wg.Add(1)
	go scanDir(dataPath, 0)
	wg.Wait()

	return backupDirs, nil
}

// Now we will connect to the database and update the Experiment table
// if entry for experiment exists, and it is already marked as BackupExists, we will take the information and create the struct
// if entry does not exist, we will create a new entry with BackupExists set to true and BackupPath
func processBackupExperimentToDB(db *gorm.DB, backupDirs []string) ([]Experiment, error) {
	var experiments []Experiment
	for _, dir := range backupDirs {
		name := filepath.Base(dir)
		var exp Experiment
		result := db.Where("name = ?", name).First(&exp)
		if result.Error != nil {
			if result.Error == gorm.ErrRecordNotFound {
				// Create new entry
				exp = Experiment{
					Name:         name,
					BackupExists: true,
					BackupPath:   dir,
				}
				db.Create(&exp)
			} else {
				fmt.Printf("Error querying database for %s: %v\n", name, result.Error)
				return nil, result.Error
			}
		} else {
			// Update existing entry if needed
			if !exp.BackupExists || exp.BackupPath != dir {
				exp.BackupExists = true
				exp.BackupPath = dir

				// Calculate disk space used by the backup directory
				dir, err := os.Stat(dir)
				if err == nil {
					exp.DiskSpace = dir.Size() / (1024 * 1024) // Convert to MB
				} else {
					fmt.Printf("Error getting disk space for %s: %v\n", dir, err)
					return nil, err
				}

				db.Save(&exp)
			}
		}
		experiments = append(experiments, exp)
	}
	return experiments, nil
}

func connectDB() (*gorm.DB, error) {
	// Set up database connection
	dbUser := os.Getenv("DB_USER")
	dbPass := os.Getenv("DB_PASSWORD")
	dbHost := os.Getenv("DB_HOST")
	dbPort := os.Getenv("DB_PORT")
	dbName := os.Getenv("DB_NAME")

	dsn := fmt.Sprintf("%s:%s@tcp(%s:%s)/%s", dbUser, dbPass, dbHost, dbPort, dbName)
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{
		PrepareStmt:                              false,
		DisableForeignKeyConstraintWhenMigrating: true,
	})

	if err != nil {
		fmt.Printf("Failed to Connect to DB: %s", err)
		return nil, err
	}
	return db, nil
}

func determineExperimentsNotBackedUp(BackupExperiments []Experiment, AllExperiments []string) ([]Experiment, error) {
	backupMap := make(map[string]bool)
	for _, exp := range BackupExperiments {
		backupMap[exp.Name] = true
	}

	var notBackedUp []Experiment
	for _, name := range AllExperiments {
		if !backupMap[name] {

			dirStat, err := os.Stat(name)
			if err != nil {
				fmt.Printf("Error getting disk space for %s: %v\n", name, err)
				return nil, err
			}
			diskSpace := dirStat.Size() / (1024 * 1024) // Convert to MB

			notBackedUp = append(notBackedUp, Experiment{
				Name:         name,
				BackupExists: false,
				BackupPath:   "",
				DiskSpace:    diskSpace,
			})
		}
	}
	return notBackedUp, nil
}

type BackupStorageInfo struct {
	Path         string
	FreeSpaceMB  int64
	UsedSpaceMB  int64
	TotalSpaceMB int64
}

func calculateBackupStorageDiskSpaceLeft(DataDirSourcePath string) ([]BackupStorageInfo, error) {
	var storageInfo []BackupStorageInfo

	// Scan /data for d* directories
	dirs, err := os.ReadDir(DataDirSourcePath)
	if err != nil {
		return nil, fmt.Errorf("error reading data directory: %v", err)
	}

	for _, dir := range dirs {
		if dir.IsDir() && (dir.Name()[0] == 'd') {
			dirPath := filepath.Join(DataDirSourcePath, dir.Name())
			var statfs syscall.Statfs_t
			err := syscall.Statfs(dirPath, &statfs)
			if err != nil {
				fmt.Printf("Error getting filesystem stats for %s: %v\n", dirPath, err)
				continue
			}

			total := statfs.Blocks * uint64(statfs.Bsize) / (1024 * 1024) // in MB
			free := statfs.Bfree * uint64(statfs.Bsize) / (1024 * 1024)   // in MB
			used := total - free

			storageInfo = append(storageInfo, BackupStorageInfo{
				Path:         dirPath,
				FreeSpaceMB:  int64(free),
				UsedSpaceMB:  int64(used),
				TotalSpaceMB: int64(total),
			})
		}
	}

	return storageInfo, nil
}

func copyExperimentLogic(dataExperiment Experiment, backupStorage BackupStorageInfo) error {
	// Determine the destination path
	// 1. Extract the 1st 6 digits from the experiment name and form the date index YYYY_MM
	dateIndex := fmt.Sprintf("%s_%s", dataExperiment.Name[0:4], dataExperiment.Name[4:6])

	// 2. Determine if experiment is master or slave
	subDir := "master"
	if filepath.Ext(dataExperiment.Name) == "_slave" {
		subDir = "slave"
	}

	// 3. Form the full destination path
	destPath := filepath.Join(backupStorage.Path, dateIndex, subDir, dataExperiment.Name)

	// 4. Perform the copy operation (omitted for brevity)
	// This could be a recursive copy of the directory.
	fmt.Printf("Copying %s to %s\n", dataExperiment.Name, destPath)

	// Assume copy is successful
	return nil
}

func copyExperimentToBackup(
	experiments []Experiment,
	storageInfo []BackupStorageInfo,
) ([]Experiment, []Experiment, error) {
	var leftoverExperiments []Experiment
	var processedExperiments []Experiment
	var mu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, 10) // Limit to 10 concurrent copies

	// Sort storageInfo by FreeSpaceMB descending
	sort.Slice(storageInfo, func(idx_left, idx_right int) bool {
		return storageInfo[idx_left].FreeSpaceMB > storageInfo[idx_right].FreeSpaceMB
	})

	for _, exp := range experiments {
		copied := false

		for i, storage := range storageInfo {
			if storage.FreeSpaceMB >= exp.DiskSpace {
				wg.Add(1)
				sem <- struct{}{} // acquire slot

				go func(exp Experiment, storageIdx int) {
					defer wg.Done()
					defer func() { <-sem }() // release slot

					// Reduce the count now to prevent other goroutines from using the same space
					mu.Lock()
					storageInfo[storageIdx].FreeSpaceMB -= exp.DiskSpace
					mu.Unlock()

					// Check that the storage still has enough space
					if storageInfo[storageIdx].FreeSpaceMB < 0 {
						mu.Lock()
						leftoverExperiments = append(leftoverExperiments, exp)
						mu.Unlock()
						return
					}

					// Determine destination path
					dateIndex := fmt.Sprintf("%s_%s", exp.Name[0:4], exp.Name[4:6])
					subDir := "master"
					destPath := filepath.Join(storageInfo[storageIdx].Path, dateIndex, subDir, exp.Name)

					err := copyDir(exp.Name, destPath)
					if err != nil {
						fmt.Printf("Error copying %s to %s: %v\n", exp.Name, destPath, err)
						mu.Lock()
						leftoverExperiments = append(leftoverExperiments, exp)
						mu.Unlock()
						return
					}

					// Successfully copied
					mu.Lock()
					processedExperiments = append(processedExperiments, Experiment{
						Name:         exp.Name,
						BackupExists: true,
						BackupPath:   destPath,
						DiskSpace:    exp.DiskSpace,
					})
					mu.Unlock()
				}(exp, i)

				copied = true
				break
			}
		}

		if !copied {
			mu.Lock()
			leftoverExperiments = append(leftoverExperiments, exp)
			mu.Unlock()
		}
	}
	wg.Wait()
	return leftoverExperiments, processedExperiments, nil
}

func recordLeftoverExperimentsToDB(db *gorm.DB, leftoverExperiments []Experiment) error {
	for _, exp := range leftoverExperiments {
		var dbExp Experiment
		result := db.Where("name = ?", exp.Name).First(&dbExp)
		if result.Error != nil {
			if result.Error == gorm.ErrRecordNotFound {
				// Create new entry
				dbExp = Experiment{
					Name:         exp.Name,
					BackupExists: false,
					BackupPath:   "",
					DiskSpace:    exp.DiskSpace,
				}
				db.Create(&dbExp)
			} else {
				fmt.Printf("Error querying database for %s: %v\n", exp.Name, result.Error)
				return result.Error
			}
		} else {
			// Update existing entry if needed
			if dbExp.BackupExists || dbExp.BackupPath != "" {
				dbExp.BackupExists = false
				dbExp.BackupPath = ""
				dbExp.DiskSpace = exp.DiskSpace // Update disk space
				db.Save(&dbExp)
			}
		}
	}
	return nil
}

func recordProcessedExperimentsToDB(db *gorm.DB, processedExperiments []Experiment, backupPath string) error {
	for _, exp := range processedExperiments {
		var dbExp Experiment
		result := db.Where("name = ?", exp.Name).First(&dbExp)
		if result.Error != nil {
			if result.Error == gorm.ErrRecordNotFound {
				// Create new entry
				dbExp = Experiment{
					Name:         exp.Name,
					BackupExists: true,
					BackupPath:   backupPath,
					DiskSpace:    exp.DiskSpace,
				}
				db.Create(&dbExp)
			} else {
				fmt.Printf("Error querying database for %s: %v\n", exp.Name, result.Error)
				return result.Error
			}
		} else {
			// Update existing entry if needed
			if !dbExp.BackupExists || dbExp.BackupPath != backupPath {
				dbExp.BackupExists = true
				dbExp.BackupPath = backupPath
				dbExp.DiskSpace = exp.DiskSpace // Update disk space
				db.Save(&dbExp)
			}
		}
	}
	return nil
}

func main() {
	// Connect to DB
	db, err := connectDB()
	if err != nil {
		fmt.Printf("Error connecting to database: %v\n", err)
		return
	}

	// Auto-migrate the Experiment struct to create/update the table
	err = db.AutoMigrate(&Experiment{})
	if err != nil {
		fmt.Printf("Error migrating database: %v\n", err)
		return
	}

	// Scan /data for backup directories
	fmt.Println("Starting backup directory scan...")
	backupDataDir := "/data"
	backupDirs, err := scanForExperiments(backupDataDir)
	if err != nil {
		fmt.Printf("Error scanning backup directories: %v\n", err)
		return
	}
	fmt.Printf("Found %d backup directories:\n", len(backupDirs))

	// Process and update database
	experiments, err := processBackupExperimentToDB(db, backupDirs)
	if err != nil {
		fmt.Printf("Error processing backup directories: %v\n", err)
		return
	}

	// Print summary
	fmt.Printf("Processed %d experiments:\n", len(experiments))
	for _, exp := range experiments {
		fmt.Printf("Experiment: %s, BackupExists: %t, BackupPath: %s, DiskSpace: %d MB\n",
			exp.Name, exp.BackupExists, exp.BackupPath, exp.DiskSpace)
	}

	fmt.Println("Backup directory scan and database update complete.")

	// Scan the Experiment directories in /Share/experiments
	experimentDataDir := "/Share/experiments"
	fmt.Println("Starting experiment directory scan...")
	experimentDirs, err := scanForExperiments(experimentDataDir)
	if err != nil {
		fmt.Printf("Error scanning experiment directories: %v\n", err)
		return
	}
	fmt.Printf("Found %d experiment directories:\n", len(experimentDirs))

	// Determine which experiments do not have backups
	notBackedUpExperiments, err := determineExperimentsNotBackedUp(experiments, experimentDirs)
	if err != nil {
		fmt.Printf("Error determining experiments not backed up: %v\n", err)
		return
	}

	fmt.Printf("Experiments without backups (%d):\n", len(notBackedUpExperiments))
	for _, exp := range notBackedUpExperiments {
		fmt.Printf("Experiment: %s, DiskSpace: %d MB\n", exp.Name, exp.DiskSpace)
	}

	// Calculate disk space left on backup storage directories
	storageInfo, err := calculateBackupStorageDiskSpaceLeft(backupDataDir)
	if err != nil {
		fmt.Printf("Error calculating backup storage disk space: %v\n", err)
		return
	}

	fmt.Println("Backup Storage Disk Space Info:")
	for _, info := range storageInfo {
		fmt.Printf("Path: %s, Free: %d MB, Used: %d MB, Total: %d MB\n",
			info.Path, info.FreeSpaceMB, info.UsedSpaceMB, info.TotalSpaceMB)
	}

	// Attempt to copy experiments without backups to available storage
	leftoverExperiments, processedExperiments, err := copyExperimentToBackup(notBackedUpExperiments, storageInfo)
	if err != nil {
		fmt.Printf("Error copying experiments to backup: %v\n", err)
		return
	}

	if len(leftoverExperiments) > 0 {
		fmt.Printf("Could not back up %d experiments due to insufficient space:\n", len(leftoverExperiments))
		for _, exp := range leftoverExperiments {
			fmt.Printf("Experiment: %s, DiskSpace: %d MB\n", exp.Name, exp.DiskSpace)
		}
	} else {
		fmt.Println("All experiments backed up successfully.")
	}

	// Record leftover experiments to DB
	err = recordLeftoverExperimentsToDB(db, leftoverExperiments)
	if err != nil {
		fmt.Printf("Error recording leftover experiments to DB: %v\n", err)
		return
	}

	// Record processed experiments to DB
	var backupPath string
	if len(storageInfo) > 0 {
		backupPath = storageInfo[0].Path
	}
	err = recordProcessedExperimentsToDB(db, processedExperiments, backupPath)
	if err != nil {
		fmt.Printf("Error recording processed experiments to DB: %v\n", err)
		return
	}

	fmt.Println("Experiment backup process complete.")

}
