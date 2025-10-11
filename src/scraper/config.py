"""Configuration module for the scraper."""

from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict


@dataclass
class Config:
    """Configuration for the scraper."""

    PROJECT_ROOT: Path = Path(__file__).resolve().parents[2]
    DATA_DIR: Path = PROJECT_ROOT / "data" / "joradp"
    DOWNLOADS_DIR: Path = DATA_DIR / "downloads"
    BASE_URL: str = "https://www.joradp.dz"
    IMPERSONATE: str = "firefox"
    CONCURRENT_DOWNLOADS: int = 5
    DOWNLOAD_TIMEOUT: int = 30
    CHUNK_SIZE: int = 8192

    MONTH_NUM: Dict[str, str] = field(
        default_factory=lambda: {
            "Janvier": "01",
            "Fevrier": "02",
            "Février": "02",
            "Mars": "03",
            "Avril": "04",
            "Mai": "05",
            "Juin": "06",
            "Juillet": "07",
            "Aout": "08",
            "Août": "08",
            "Septembre": "09",
            "Octobre": "10",
            "Novembre": "11",
            "Decembre": "12",
            "Décembre": "12",
        }
    )

    def get_data_dir(self) -> Path:
        """Get the data directory."""
        return self.DATA_DIR

    def get_ndjson_path(self, year: int) -> Path:
        """Get the path to the NDJSON file for a given year."""
        return self.DATA_DIR / f"joradp_{year}.ndjson"

    def get_year_download_dir(self, year: int) -> Path:
        """Get the download directory for a given year."""
        return self.DOWNLOADS_DIR / str(year)


# Global configuration instance
config = Config()
