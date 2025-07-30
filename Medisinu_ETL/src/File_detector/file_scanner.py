from typing import List
import glob

from src.File_detector.extension_types import Extension_types


def scan_files(directory: str, file_extension: str) -> List:
    """
    Scan the specified directory for files with the given extension.
    Args:
        - directory (str): The directory to scan.
        - file_extension (str): The file extension to look for.
    Returns:
        - List: A list of file paths that match the specified extension.
    """
    if file_extension not in Extension_types:
        raise ValueError(f"Unsupported file extension: {file_extension}")

    pattern = f"{directory}/*.{file_extension}"
    files = glob.glob(pattern)
    if not files:
        raise FileNotFoundError(f"No files found with extension '{file_extension}' in directory '{directory}'")
    
    return files
    
