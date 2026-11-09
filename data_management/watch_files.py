import shutil

from lib.mongo_connection import MongoConnection
from services.dlu_filesystem import DLUFileHandler, DirectoryInfo, DLUFile
from services.dlu_package_inventory import DLUPackageInventory
from services.dlu_state import DLUState, PackageState
from services.dlu_management import DluManagement
from model.dlu_package import DLUPackage
from services.dlu_mongo import DLUMongo

from dotenv import load_dotenv
import logging
import time
import os
from pathlib import Path

logger = logging.getLogger("services-dlu_package_watcher")
logger.setLevel(logging.INFO)
load_dotenv()


class DLUWatcher:   
    def __init__ (self, db: DLUPackageInventory = None):
        if db:
            self.db = db
        else:
            self.db = DLUPackageInventory()
        self.mongo_connection = MongoConnection().get_mongo_connection()
        self.dlu_mongo = DLUMongo(self.mongo_connection)
        self.dlu_management = DluManagement()
        self.dlu_file_handler = DLUFileHandler()
        self.dluPackage = DLUPackage()
        self.dlu_state = DLUState()
        self.slide_management = SlideManagement(self.dlu_management)
        self.globus_data_directory = '/globus'
        self.dlu_data_directory = '/data'
    
    def watch_for_files(self):
        files = self.db.get_dlu_file("yes")
        if len(files) == 0:
            logger.info(
                "No records were found with status 'yes' "
            )
        else:
            self.update_files_for_globus(files)
            self.move_packages_to_DLU(files)
    
    def watch_for_side_manifest_records(self):
        equal_num_rows = self.dlu_management.get_equal_num_rows()
        if equal_num_rows == 1:
            logger.info("No new records found in slide_manifest_import")
        else:
            self.update_slide_scan_curation()
    
    def update_slide_scan_curation(self):
        logger.info("Importing new row(s) into slide_scan_curation")
        new_records = self.dlu_management.get_new_slide_manifest_import_rows()
        for record in new_records:
            redcap_id = self.dlu_management.get_spectrack_redcap_record_id(record["outside_acc"])
            slide_scan_tuple = (record["image_id"], record["outside_acc"], redcap_id)
            query_string = self.dlu_management.insert_into_slide_scan_curation(slide_scan_tuple)
            logger.info(query_string)
            
    def update_files_for_globus(self, files):
        for index, file_result in enumerate(files):
            logger.info("Setting file status to 'waiting' on package " + file_result['dlu_package_id'])
            self.db.set_dlu_file_waiting("yes", file_result['dlu_package_id'])

    def process_file_paths(self, file_list: list[DLUFile]) -> list:
        dlu_files = []
        for file in file_list:
            file.path = self.dlu_file_handler.split_path(file.path)['file_path']
            dlu_files.append(file)
        return dlu_files
    
    def pickup_waiting_files(self):
        files_in_waiting = self.db.get_waiting_files()
        if len(files_in_waiting) == 0:
            return  logger.info(
                "No records were found with status 'waiting'"
            )
        else:
            self.move_packages_to_DLU(packages_in_waiting)
            
    def check_disk_space(self, source_dir, target_dir, package_id):
        try:
            source_size = self.get_directory_size(source_dir)
            logger.info(f"Package {package_id}: Source directory size: {self.format_size(source_size)}")
            
            if source_size == 0:
                error_msg = f"Error: Source directory {source_dir} is empty for package {package_id}. Skipping."
                logger.warning(error_msg)
                self.dlu_management.update_dlu_package(package_id, { "globus_dlu_status": f"Error: Source directory {source_dir} is empty for package {package_id}" })
                self.dlu_management.set_dlu_package_error(package_id)
                return False
            
            target_check_path = target_dir
            if not os.path.exists(target_check_path):
                target_check_path = os.path.dirname(target_check_path)
            
            available_space = shutil.disk_usage(target_check_path).free
            
            # Add 5% buffer
            required_space = int(source_size * 1.05)

            if available_space < required_space:
                error_msg = (f"Error: Insufficient disk space for package {package_id}. "
                            f"Required: {self.format_size(required_space)}, "
                            f"Available: {self.format_size(available_space)}. Skipping.")
                logger.warning(error_msg)
                self.dlu_management.update_dlu_package(package_id, { "globus_dlu_status": f"Error: Insufficient disk space for package {package_id}" })
                self.dlu_management.set_dlu_package_error(package_id)
                return False
            
            logger.info(f"Package {package_id}: Space check passed. "
                    f"Source size: {self.format_size(source_size)}, "
                    f"Available: {self.format_size(available_space)}")
            return True
        
        except Exception as e:
            error_msg = f"Error: Failed to check disk space for package {package_id}: {str(e)}"
            logger.error(error_msg)
            self.dlu_management.update_dlu_package(package_id, { "globus_dlu_status": error_msg })
            self.dlu_management.set_dlu_package_error(package_id)
            return False
        
    def get_directory_size(self, directory):
        total_size = 0
        try:
            for dirpath, dirnames, filenames in os.walk(directory):
                for filename in filenames:
                    filepath = os.path.join(dirpath, filename)
                    try:
                        total_size += os.path.getsize(filepath)
                    except (OSError, IOError):
                        logger.warning(f"Could not access file: {filepath}")
                        continue
            return total_size
        except Exception as e:
            logger.error(f"Error calculating directory size for {directory}: {str(e)}")
            raise

    def format_size(self, size_in_bytes):
        for unit in ['B', 'KB', 'MB', 'GB', 'TB']:
            if size_in_bytes < 1024.0:
                return f"{size_in_bytes:.2f} {unit}"
            size_in_bytes /= 1024.0
        return f"{size_in_bytes:.2f} PB"

    def move_packages_to_DLU(self, packages):
        file_list = None
        for _, package in enumerate(packages):
            package_id = package['dlu_package_id']
            logger.info("Moving package " + package_id)

            self.dlu_management.update_dlu_package(package_id, { "globus_dlu_status": "processing" })
            globus_data_directory = '/globus/' + package_id
            target_directory = os.path.join(self.dlu_data_directory, "package_" + package_id)

            if not os.path.isdir(globus_data_directory):
                error_msg = "Error: package " + package_id + " not found in directory " + globus_data_directory + "."
                logger.info(error_msg + " Skipping.")
                self.dlu_management.update_dlu_package(package_id, { "globus_dlu_status": error_msg })
                continue
            
            if not self.check_disk_space(globus_data_directory, target_directory, package_id):
                continue

            if package['dlu_packageType'] == 'Whole Slide Images' and package['globus_dlu_status'] != 'recalled':
                success = self.do_wsi_file_renames(globus_data_directory, package_id)
                if not success:
                    continue
                else:
                    skip_copy = True

            if not skip_copy:
                directory_info = DirectoryInfo(globus_data_directory)
                if not self.is_directory_valid(directory_info, package_id):
                    continue

                if directory_info.file_count == 0 and directory_info.subdir_count == 1:
                    contents = "".join(directory_info.dir_contents)
                    top_level_subdir = package_id + "/" + contents
                    file_list = self.dlu_file_handler.match_files(top_level_subdir)
                else:
                    file_list = self.dlu_file_handler.match_files(package_id)

            self.dlu_file_handler.copy_files(package_id, self.process_file_paths(directory_info.file_details))
            self.dlu_file_handler.chown_dir(package_id, file_list, int(os.environ['dlu_user']))
            file_info = self.dlu_management.insert_dlu_files(package_id, file_list)
            self.dlu_management.update_dlu_package(package_id, { "globus_dlu_status": "success" })
            self.dlu_management.update_dlu_package(package_id, { "ready_to_move_from_globus": "done" })
            self.dlu_mongo.update_package_files(package_id, file_info)
            
            self.dlu_state.set_package_state(package_id, PackageState.UPLOAD_SUCCEEDED)
            self.dlu_state.clear_cache()

    def fill_in_null_package_ids(self):
        self.slide_management.fill_in_package_ids()

    def do_wsi_file_renames(self, globus_data_directory: str, package_id: str):
        logger.info("starting rename process")
        error_msg = ""
        slide_scan_info = self.dlu_management.find_slide_scan_info_by_package_id(package_id)
        if slide_scan_info is None or len(slide_scan_info) == 0:
            self.log_err_message_slide_rename("Error: Package not found in slide_scan_v", package_id)
            return False

        missing_slides = self.dlu_management.is_package_missing_slides(package_id)
        if missing_slides is not None and len(missing_slides) > 0:
            self.log_err_message_slide_rename( "Error: Package is missing slides", package_id)
            return False

        slides_in_error = self.dlu_management.is_slides_in_error(package_id)
        if slides_in_error is not None and len(slides_in_error) > 0:
            self.log_err_message_slide_rename("Error: Package has some slides in error", package_id)
            return False

        unapproved_files = self.dlu_management.find_not_approved_filenames(package_id)
        if unapproved_files is not None and len(unapproved_files) > 0:
            self.log_err_message_slide_rename("Error: Package has unapproved filenames", package_id)
            return False

        directory_info = DirectoryInfo(globus_data_directory, calculate_checksums=False)
        if not self.is_directory_valid(directory_info, package_id):
            # This method logs errors in it, so no need to continue, or capture error message
            return False

        if directory_info.file_count == 0 or directory_info.file_count != len(slide_scan_info):
            self.log_err_message_slide_rename("Error: Globus file count does not match expectation", package_id)
            return False

        # No need to calc checksums here, we just need the list of files
        file_list = self.dlu_file_handler.match_files(package_id, calculate_checksums=False)
        expected_slides = []
        slide_name_map = {}
        for slide in slide_scan_info:
            expected_slides.append(slide['source_file_name'])
            slide_name_map[slide['source_file_name']] = slide['new_file_name']
        for file in file_list:
            if file.name not in expected_slides:
                error_msg = "Error: Filenames in directory do not match slide_scan_curation info"
                continue

        if error_msg != "":
            self.dlu_management.update_dlu_package(package_id, {"globus_dlu_status": error_msg})
            return False

        copied_files = self.dlu_file_handler.rename_and_move_files(file_list, slide_name_map, package_id)
        if len(copied_files) == 0:
            return False

        self.dlu_file_handler.chown_dir(package_id, copied_files, int(os.environ['dlu_user']))
        file_info = self.dlu_management.insert_dlu_files(package_id=package_id, file_list=copied_files)
        self.dlu_management.update_dlu_package(package_id, {"globus_dlu_status": "success"})
        self.dlu_management.update_dlu_package(package_id, {"ready_to_move_from_globus": "done"})
        self.dlu_mongo.update_package_files(package_id, file_info)

        self.dlu_state.set_package_state(package_id, PackageState.UPLOAD_SUCCEEDED)
        self.dlu_state.clear_cache()

        return True

    def log_err_message_slide_rename(self, error_msg, package_id):
        logger.error(error_msg + " for package: " + package_id)
        self.dlu_management.update_dlu_package(package_id, {"globus_dlu_status": error_msg})

    def is_directory_valid(self, directory_info, package_id):
        logger.info("checking if directory is valid")
        if directory_info.file_count == 0 and directory_info.subdir_count == 0:
            error_msg = "Error: package " + package_id + " has no files or top level subdirectory"
            logger.info(error_msg + " Skipping.")
            self.dlu_management.update_dlu_package(package_id, {"globus_dlu_status": error_msg})
            return False
        return True
    
    def mark_packages_with_error(self):
        failed_uploads = self.dlu_mongo.find_by_upload_failed()
        for failed_upload in failed_uploads:
            package_id = failed_upload["packageId"]
            package = self.dlu_management.get_package(package_id)
            if package is not None:
                if package['dlu_error'] == 1:
                    continue
                else:
                    self.dlu_management.set_dlu_package_error(failed_upload["packageId"])
                    logger.info("Marked package " + failed_upload["packageId"] + " as error due to UPLOAD_FAILED in MongoDB")
            
        

if __name__ == "__main__":
    dlu_watcher = DLUWatcher()
    dlu_watcher.pickup_waiting_packages()
    while True:
        dlu_watcher.watch_for_packages()
        dlu_watcher.watch_for_side_manifest_records()
        dlu_watcher.fill_in_null_package_ids()
        dlu_watcher.mark_packages_with_error()
        time.sleep(60) 
