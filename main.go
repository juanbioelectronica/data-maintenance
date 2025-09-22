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
	"sync/atomic"
	"syscall"
)

// Hypercell Data directory structure
// Contains 14-digit number followed by _ underscores and extra information
// Example: 20230101123045_bioe_run_master
// This go script will ensure backups of experiments are placed in the Hard Drives /data/d* directories
// We will write to a db containing the following information in tables
type Experiment struct {
	gorm.Model
	ExperimentName string `gorm:"not null;type:varchar(255)"`
	NucName        string `gorm:"not null;type:varchar(50)"`
	BackupExists   bool   `gorm:"default:false"`
	BackupPath     string `gorm:"type:varchar(255);default:''"`
	DiskSpace      int64  `gorm:"default:0"` // in KB
}

func (e *Experiment) BeforeCreate(tx *gorm.DB) (err error) {
	// Ensure Name follows the 14-digit format
	if len(e.ExperimentName) < 15 {
		return fmt.Errorf("experiment name must be at least 15 characters long")
	}
	// Additional validation can be added here
	return nil
}

func (e *Experiment) AfterCreate(tx *gorm.DB) (err error) {
	// Log creation or perform additional actions
	fmt.Printf("Experiment %s created with ID %d\n", e.ExperimentName, e.ID)
	return nil
}

func (e *Experiment) AfterUpdate(tx *gorm.DB) (err error) {
	// Log update or perform additional actions
	fmt.Printf("Experiment %s updated with diskSpace: %s\n", e.ExperimentName, e.DiskSpace)
	return nil
}

func (e *Experiment) AfterDelete(tx *gorm.DB) (err error) {
	// Log deletion or perform cleanup
	fmt.Printf("Experiment %s deleted\n", e.ExperimentName)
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
	var errors []error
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
			mu.Lock()
			errors = append(errors, err)
			mu.Unlock()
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

	if len(errors) > 0 {
		return nil, fmt.Errorf("errors occurred during scan: %v", errors)
	}

	// Sort the directories for consistent output
	sort.Strings(backupDirs)

	return backupDirs, nil
}

// Now we will connect to the database and update the Experiment table
// if entry for experiment exists, and it is already marked as BackupExists, we will take the information and create the struct
// if entry does not exist, we will create a new entry with BackupExists set to true and BackupPath
func processBackupExperimentToDB(db *gorm.DB, backupDirs []string) ([]Experiment, error) {
	var experiments []Experiment
	for _, dir := range backupDirs {
		name := filepath.Base(dir)
		NucName := ""
		// Parse out the NucName from the fullpath
		// Ex. /data/d1/2023_08/slave/20230815123045_bioe_run
		parts := filepath.SplitList(dir)
		fmt.Println("Debugging parts:")
		fmt.Println(parts)
		if len(parts) >= 3 {
			NucName = parts[len(parts)-3] // Get the nuc name from the path
		}
		// NucName must be master or slave
		if NucName != "master" && NucName != "slave" {
			NucName = "unknown"
		}

		var exp Experiment
		// results must match both name and nucname
		result := db.Where("experiment_name = ? AND nuc_name = ?", name, NucName).First(&exp)
		// If not found, create new entry
		if result.Error != nil {
			if result.Error == gorm.ErrRecordNotFound {
				// Create new entry
				exp = Experiment{
					ExperimentName: name,
					NucName:        NucName,
					BackupExists:   true,
					BackupPath:     dir,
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
				exp.NucName = NucName

				// Calculate disk space used by the backup directory
				dir, err := os.Stat(dir)
				if err == nil {
					du_space, err := DirSize(dir.Name())
					if err == nil {
						exp.DiskSpace = du_space / 1024 // Convert to kB
					} else {
						fmt.Printf("Error calculating disk space for %s: %v\n", dir.Name(), err)
						exp.DiskSpace = 0
					}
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

	dsn := fmt.Sprintf("%s:%s@tcp(%s:%s)/%s?parseTime=true&loc=Local", dbUser, dbPass, dbHost, dbPort, dbName)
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
		backupMap[exp.ExperimentName] = true
	}

	var notBackedUp []Experiment
	for _, name := range AllExperiments {
		experimentName := filepath.Base(name)

		if !backupMap[experimentName] {

			du_space, err := DirSize(name)
			if err != nil {
				fmt.Printf("Error calculating disk space for %s: %v\n", name, err)
				return nil, err
			}
			diskSpace := du_space / 1024 // Convert to kB

			notBackedUp = append(notBackedUp, Experiment{
				ExperimentName: experimentName,
				BackupExists:   false,
				// Storing full path for reference in the copy operation
				BackupPath: name,
				DiskSpace:  diskSpace,
			})
		}
	}
	return notBackedUp, nil
}

type BackupStorageInfo struct {
	Path         string
	FreeSpaceKB  int64
	UsedSpaceKB  int64
	TotalSpaceKB int64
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

			total := statfs.Blocks * uint64(statfs.Bsize) / (1024) // in kB
			free := statfs.Bfree * uint64(statfs.Bsize) / (1024)   // in kB
			used := total - free

			storageInfo = append(storageInfo, BackupStorageInfo{
				Path:         dirPath,
				FreeSpaceKB:  int64(free),
				UsedSpaceKB:  int64(used),
				TotalSpaceKB: int64(total),
			})
		}
	}

	return storageInfo, nil
}

func copyExperimentLogic(dataExperiment Experiment, backupStorage BackupStorageInfo) error {
	// Determine the destination path
	// 1. Extract the 1st 6 digits from the experiment name and form the date index YYYY_MM
	dateIndex := fmt.Sprintf("%s_%s", dataExperiment.ExperimentName[0:4], dataExperiment.ExperimentName[4:6])

	// 2. Determine if experiment is master or slave
	subDir := "master"
	if filepath.Ext(dataExperiment.ExperimentName) == "_slave" {
		subDir = "slave"
	}

	// 3. Form the full destination path
	destPath := filepath.Join(backupStorage.Path, dateIndex, subDir, dataExperiment.ExperimentName)

	// 4. Perform the copy operation (omitted for brevity)
	// This could be a recursive copy of the directory.
	fmt.Printf("Copying %s to %s\n", dataExperiment.ExperimentName, destPath)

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

	// Sort storageInfo by FreeSpaceKB descending
	sort.Slice(storageInfo, func(idx_left, idx_right int) bool {
		return storageInfo[idx_left].FreeSpaceKB > storageInfo[idx_right].FreeSpaceKB
	})

	for _, exp := range experiments {
		copied := false

		for i, storage := range storageInfo {
			if storage.FreeSpaceKB >= exp.DiskSpace {
				wg.Add(1)
				sem <- struct{}{} // acquire slot

				go func(exp Experiment, storageIdx int) {
					defer wg.Done()
					defer func() { <-sem }() // release slot

					// Reduce the count now to prevent other goroutines from using the same space
					mu.Lock()
					storageInfo[storageIdx].FreeSpaceKB -= exp.DiskSpace
					mu.Unlock()

					// Check that the storage still has enough space
					if storageInfo[storageIdx].FreeSpaceKB < 0 {
						mu.Lock()
						leftoverExperiments = append(leftoverExperiments, exp)
						mu.Unlock()
						return
					}

					// Determine destination path
					dateIndex := fmt.Sprintf("%s_%s", exp.ExperimentName[0:4], exp.ExperimentName[4:6])
					subDir := "master"
					destPath := filepath.Join(storageInfo[storageIdx].Path, dateIndex, subDir, exp.ExperimentName)
					fmt.Printf("Copying %s to %s\n", exp.BackupPath, destPath)

					// Backup Path is actually the source path in this context for experiments that need to be copied
					err := copyDir(exp.BackupPath, destPath)
					if err != nil {
						fmt.Printf("Error copying %s to %s: %v\n", exp.ExperimentName, destPath, err)
						mu.Lock()
						leftoverExperiments = append(leftoverExperiments, exp)
						mu.Unlock()
						return
					}

					// Successfully copied
					mu.Lock()
					processedExperiments = append(processedExperiments, Experiment{
						ExperimentName: exp.ExperimentName,
						BackupExists:   true,
						BackupPath:     destPath,
						DiskSpace:      exp.DiskSpace,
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
		result := db.Where("experiment_name = ?", exp.ExperimentName).First(&dbExp)
		if result.Error != nil {
			if result.Error == gorm.ErrRecordNotFound {
				// Create new entry
				dbExp = Experiment{
					ExperimentName: exp.ExperimentName,
					BackupExists:   false,
					BackupPath:     "",
					DiskSpace:      exp.DiskSpace,
				}
				db.Create(&dbExp)
			} else {
				fmt.Printf("Error querying database for %s: %v\n", exp.ExperimentName, result.Error)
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
		result := db.Where("experiment_name = ?", exp.ExperimentName).First(&dbExp)
		if result.Error != nil {
			if result.Error == gorm.ErrRecordNotFound {
				// Create new entry
				dbExp = Experiment{
					ExperimentName: exp.ExperimentName,
					BackupExists:   true,
					BackupPath:     backupPath,
					DiskSpace:      exp.DiskSpace,
				}
				db.Create(&dbExp)
			} else {
				fmt.Printf("Error querying database for %s: %v\n", exp.ExperimentName, result.Error)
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

func DirSize(path string) (int64, error) {
	var total int64
	sizeCh := make(chan int64, 1024) // buffered channel for throughput
	errCh := make(chan error, 1)
	var wg sync.WaitGroup

	// 8 workers to consume file sizes
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for sz := range sizeCh {
				// add atomically to total
				// avoid race condition
				atomic.AddInt64(&total, sz)
			}
		}()
	}

	// Walk directory tree
	go func() {
		defer close(sizeCh)
		err := filepath.Walk(path, func(_ string, info os.FileInfo, err error) error {
			if err != nil {
				return err
			}
			if !info.IsDir() {
				sizeCh <- info.Size()
			}
			return nil
		})
		if err != nil {
			errCh <- err
		}
		close(errCh)
	}()

	// wait for workers
	wg.Wait()

	// check errors
	if err := <-errCh; err != nil {
		return 0, err
	}
	return total, nil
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
		fmt.Printf("Experiment: %s, BackupExists: %t, BackupPath: %s, DiskSpace: %d KB\n",
			exp.ExperimentName, exp.BackupExists, exp.BackupPath, exp.DiskSpace)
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
		fmt.Printf("Experiment: %s, DiskSpace: %d KB\n", exp.ExperimentName, exp.DiskSpace)
	}

	// Calculate disk space left on backup storage directories
	storageInfo, err := calculateBackupStorageDiskSpaceLeft(backupDataDir)
	if err != nil {
		fmt.Printf("Error calculating backup storage disk space: %v\n", err)
		return
	}

	fmt.Println("Backup Storage Disk Space Info:")
	for _, info := range storageInfo {
		fmt.Printf("Path: %s, Free: %d KB, Used: %d KB, Total: %d KB\n",
			info.Path, info.FreeSpaceKB, info.UsedSpaceKB, info.TotalSpaceKB)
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
			fmt.Printf("Experiment: %s, DiskSpace: %d KB\n", exp.ExperimentName, exp.DiskSpace)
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
