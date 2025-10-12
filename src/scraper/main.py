"""
Main entry point for the legal documents scraper.

This module provides the core functions for extracting and downloading
legal documents from the JORADP website, with a CLI interface.
"""

import argparse
import asyncio
import sys
from datetime import datetime
from pathlib import Path
from typing import Dict

import polars as pl
from curl_cffi.requests import AsyncSession
from selectolax.parser import HTMLParser

from .config import config
from .utils import (
    download_single_document,
    extract_text_from_pdf,
    load_dataframe_from_ndjson,
    parse_html_for_documents,
    save_dataframe_to_ndjson,
    summarize_single_document,
)


async def extract(year: int) -> Dict[str, str]:
    """
    Extract document metadata for a given year and save it to a file.

    Args:
        year: Year of documents to extract
    """
    try:
        data_dir = config.get_data_dir()
        data_dir.mkdir(parents=True, exist_ok=True)
        async with AsyncSession(impersonate=config.IMPERSONATE) as client:
            response = await client.get(url=f"{config.BASE_URL}/JRN/ZF{year}.htm")
            response.raise_for_status()
            if response.status_code == 200:
                parsed_html = HTMLParser(response.text)
                data = parse_html_for_documents(parsed_html, year)
                df = pl.DataFrame(data=data).with_columns(
                    date=pl.col("date").str.to_date(format="%d-%m-%Y")
                )

                output_file = config.get_ndjson_path(year)
                save_dataframe_to_ndjson(df, output_file)
                print(f"Successfully extracted documents, count={df.height}")
                return {"message": "Extraction successful", "success": True}
            else:
                print(f"Failed to fetch page, status_code={response.status_code}")
                return {
                    "message": f"Status code {response.status_code}",
                    "success": False,
                }
    except Exception as e:
        print(f"Failed to fetch page {str(e)}")
        return {"message": str(e), "success": False}


async def download_documents(year: int) -> Dict[str, str]:
    """
    Load documents for a given year and download them asynchronously.

    Args:
        year: Year of documents to download
    """
    ndjson_file = config.get_ndjson_path(year)

    try:
        df = load_dataframe_from_ndjson(ndjson_file)

        to_download = df.filter(pl.col("is_downloaded").not_())

        if to_download.is_empty():
            print("All documents are already downloaded")
            return {"message": "No documents to download", "success": True}

        print(f"Documents to download, count={len(to_download)}")

        year_download_dir = config.get_year_download_dir(year)
        year_download_dir.mkdir(parents=True, exist_ok=True)

        semaphore = asyncio.Semaphore(config.CONCURRENT_DOWNLOADS)
        timeout_config = {"timeout": config.DOWNLOAD_TIMEOUT}

        async with AsyncSession(
            impersonate=config.IMPERSONATE, **timeout_config
        ) as session:
            tasks = [
                asyncio.create_task(
                    download_single_document(
                        session,
                        semaphore,
                        row["id"],
                        row["url"],
                        year_download_dir / f"{row['id']}.pdf",
                    )
                )
                for row in to_download.iter_rows(named=True)
            ]

            download_results = await asyncio.gather(*tasks)

        results_df = pl.DataFrame(download_results)

        # Update the original dataframe using the more efficient `update`
        df = df.update(results_df, on="id", how="full")

        # Save the updated dataframe
        save_dataframe_to_ndjson(df, ndjson_file)

        successful_downloads = df["is_downloaded"].sum()
        print(
            f"Download complete, successful={successful_downloads}, total={df.height}"
        )

        if not df.filter(pl.col("is_downloaded").not_()).is_empty():
            return {
                "message": "Some documents failed to download",
                "success": False,
            }

        return {
            "message": "All documents downloaded successfully",
            "success": True,
        }
    except Exception as e:
        print(f"Error during download process {str(e)}")
        return {"message": str(e), "success": False}


async def parse_documents(year: int, max_pages: int = 2) -> Dict[str, str]:
    """
    Parse text from downloaded PDF documents.

    Args:
        year: Year of documents to parse
        max_pages: Maximum number of pages to extract from each PDF (default: 2)
    """
    ndjson_file = config.get_ndjson_path(year)

    try:
        df = load_dataframe_from_ndjson(ndjson_file)

        # Filter documents that are downloaded and have output_path
        to_parse = df.filter(
            pl.col("is_downloaded")
            & pl.col("output_path").is_not_null()
            & pl.col("is_parsed").not_()
        )

        if to_parse.is_empty():
            print("All documents are already parsed or no documents to parse")
            return {"message": "No documents to parse", "success": True}

        print(f"Documents to parse, count={to_parse.height}")

        # Extract text from each PDF
        parsed_data = []
        for row in to_parse.iter_rows(named=True):
            pdf_path = Path(row["output_path"])

            if not pdf_path.exists():
                print(f"PDF file not found: {pdf_path}")
                parsed_data.append(
                    {
                        "id": row["id"],
                        "text": None,
                        "is_parsed": False,
                        "updated_at": datetime.now(),
                    }
                )
                continue

            print(f"Parsing document: {row['id']}")
            text = extract_text_from_pdf(pdf_path, row["language"], max_pages)

            parsed_data.append(
                {
                    "id": row["id"],
                    "text": text if text else None,
                    "is_parsed": bool(text),
                    "updated_at": datetime.now(),
                }
            )

        # Create dataframe from parsed results
        results_df = pl.DataFrame(parsed_data)

        # Update the original dataframe
        df = df.update(results_df, on="id", how="full")

        # Save the updated dataframe
        save_dataframe_to_ndjson(df, ndjson_file)

        successful_parses = df["is_parsed"].sum()
        print(f"Parsing complete, successful={successful_parses}, total={df.height}")

        if (
            df.filter(
                pl.col("is_downloaded")
                & pl.col("output_path").is_not_null()
                & pl.col("is_parsed").not_()
            ).height
            > 0
        ):
            return {
                "message": "Some documents failed to parse",
                "success": False,
            }

        return {
            "message": "All documents parsed successfully",
            "success": True,
        }
    except Exception as e:
        print(f"Error during parsing process {str(e)}")
        return {"message": str(e), "success": False}


async def summarize_documents(
    year: int, concurrent_summarizations: int = 1
) -> Dict[str, str]:
    """
    Summarize parsed documents using ChatGPT via browser automation.

    Args:
        year: Year of documents to summarize
        concurrent_summarizations: Number of concurrent summarization tasks (default: 1)
    """
    ndjson_file = config.get_ndjson_path(year)

    try:
        df = load_dataframe_from_ndjson(ndjson_file)

        # Filter documents that are parsed, have text content, and are not yet summarized
        to_summarize = df.filter(
            pl.col("is_parsed")
            & pl.col("text").is_not_null()
            & pl.col("is_summarized").not_()
        )

        if to_summarize.is_empty():
            print("All documents are already summarized or no documents to summarize")
            return {"message": "No documents to summarize", "success": True}

        print(f"Documents to summarize, count={to_summarize.height}")

        # Create semaphore for concurrency control
        semaphore = asyncio.Semaphore(concurrent_summarizations)

        # Create summarization tasks
        tasks = [
            asyncio.create_task(
                summarize_single_document(
                    semaphore,
                    row["id"],
                    row["text"],
                    row["language"],
                )
            )
            for row in to_summarize.iter_rows(named=True)
        ]

        # Execute all tasks
        summarization_results = await asyncio.gather(*tasks)

        # Create dataframe from results
        results_df = pl.DataFrame(summarization_results)

        # Update the original dataframe
        df = df.update(results_df, on="id", how="full")

        # Save the updated dataframe
        save_dataframe_to_ndjson(df, ndjson_file)

        successful_summarizations = df["is_summarized"].sum()
        print(
            f"Summarization complete, successful={successful_summarizations}, total={df.height}"
        )

        if (
            df.filter(
                pl.col("is_parsed")
                & pl.col("text").is_not_null()
                & pl.col("is_summarized").not_()
            ).height
            > 0
        ):
            return {
                "message": "Some documents failed to summarize",
                "success": False,
            }

        return {
            "message": "All documents summarized successfully",
            "success": True,
        }
    except Exception as e:
        print(f"Error during summarization process {str(e)}")
        return {"message": str(e), "success": False}


async def run_pipeline(
    year: int,
    max_retries: int = 3,
    retry_delay: int = 0,
    max_pages: int = 2,
    concurrent_summarizations: int = 1,
) -> None:
    """
    Run the complete pipeline: extract metadata, download documents, parse text, and summarize.

    Args:
        year: Year of documents to process
        max_retries: Maximum number of retry attempts for failed operations (default: 3)
        retry_delay: Seconds to wait between retry attempts (default: 0, no wait)
        max_pages: Maximum number of pages to extract from each PDF (default: 2)
        concurrent_summarizations: Number of concurrent summarization tasks (default: 1)
    """
    print("Starting complete pipeline")

    # Step 1: Extract metadata with retry mechanism
    extract_result = None
    for attempt in range(1, max_retries + 1):
        print(f"Extraction attempt {attempt}/{max_retries}")
        extract_result = await extract(year)

        if extract_result.get("success"):
            print("Extraction successful")
            break
        else:
            print(f"Extraction failed: {extract_result.get('message')}")
            if attempt < max_retries:
                if retry_delay > 0:
                    print(
                        f"Waiting {retry_delay} seconds before retry... ({attempt}/{max_retries})"
                    )
                    await asyncio.sleep(retry_delay)
                else:
                    print(f"Retrying extraction... ({attempt}/{max_retries})")

    # Check if extraction ultimately failed
    if not extract_result or not extract_result.get("success"):
        print(f"Extraction failed after {max_retries} attempts. Pipeline aborted.")
        return

    # Step 2: Download documents with retry mechanism
    download_result = None
    for attempt in range(1, max_retries + 1):
        print(f"Download attempt {attempt}/{max_retries}")
        download_result = await download_documents(year)

        if download_result.get("success"):
            print("Download successful")
            break
        else:
            print(f"Download failed: {download_result.get('message')}")
            if attempt < max_retries:
                if retry_delay > 0:
                    print(
                        f"Waiting {retry_delay} seconds before retry... ({attempt}/{max_retries})"
                    )
                    await asyncio.sleep(retry_delay)
                else:
                    print(f"Retrying download... ({attempt}/{max_retries})")

    # Check if download ultimately failed
    if not download_result or not download_result.get("success"):
        print(f"Download failed after {max_retries} attempts. Pipeline aborted.")
        return

    # Step 3: Parse documents with retry mechanism
    parse_result = None
    for attempt in range(1, max_retries + 1):
        print(f"Parse attempt {attempt}/{max_retries}")
        parse_result = await parse_documents(year, max_pages)

        if parse_result.get("success"):
            print("Parsing successful")
            break
        else:
            print(f"Parsing failed: {parse_result.get('message')}")
            if attempt < max_retries:
                if retry_delay > 0:
                    print(
                        f"Waiting {retry_delay} seconds before retry... ({attempt}/{max_retries})"
                    )
                    await asyncio.sleep(retry_delay)
                else:
                    print(f"Retrying parsing... ({attempt}/{max_retries})")

    # Check if parsing ultimately failed
    if not parse_result or not parse_result.get("success"):
        print(f"Parsing failed after {max_retries} attempts. Pipeline aborted.")
        return

    # Step 4: Summarize documents with retry mechanism
    summarize_result = None
    for attempt in range(1, max_retries + 1):
        print(f"Summarization attempt {attempt}/{max_retries}")
        summarize_result = await summarize_documents(year, concurrent_summarizations)

        if summarize_result.get("success"):
            print("Summarization successful")
            break
        else:
            print(f"Summarization failed: {summarize_result.get('message')}")
            if attempt < max_retries:
                if retry_delay > 0:
                    print(
                        f"Waiting {retry_delay} seconds before retry... ({attempt}/{max_retries})"
                    )
                    await asyncio.sleep(retry_delay)
                else:
                    print(f"Retrying summarization... ({attempt}/{max_retries})")

    # Check if summarization ultimately failed
    if not summarize_result or not summarize_result.get("success"):
        print(f"Summarization failed after {max_retries} attempts. Pipeline aborted.")
        return

    print("Pipeline complete")


def create_cli() -> argparse.ArgumentParser:
    """Create and configure the CLI argument parser."""
    parser = argparse.ArgumentParser(
        description="Legal Documents Scraper - Extract and download documents from JORADP",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Run complete pipeline for 2025 (extract + download + parse + summarize)
  python -m scraper.main pipeline --year 2025

  # Run pipeline with custom retry count
  python -m scraper.main pipeline --year 2025 --retries 5

  # Run pipeline with retries and delay between attempts
  python -m scraper.main pipeline --year 2025 --retries 3 --retry-delay 5

  # Run pipeline with custom page extraction and summarization settings
  python -m scraper.main pipeline --year 2025 --max-pages 3 --concurrent-summarizations 3

  # Extract metadata only
  python -m scraper.main extract --year 2025

  # Download documents only (requires extracted metadata)
  python -m scraper.main download --year 2025

  # Parse documents only (requires downloaded documents)
  python -m scraper.main parse --year 2025

  # Parse with custom settings (3 pages starting from page index 3)
  python -m scraper.main parse --year 2025 --max-pages 3

  # Summarize documents only (requires parsed documents)
  python -m scraper.main summarize --year 2025

  # Summarize with custom concurrency
  python -m scraper.main summarize --year 2025 --concurrent-summarizations 3

  # Run with debug logging and colored output
  python -m scraper.main pipeline --year 2025 --log-level DEBUG

  # Run in production mode with JSON logs
  python -m scraper.main pipeline --year 2025 --env production

  # Run with custom configuration
  python -m scraper.main pipeline --year 2025 --concurrent 10 --timeout 60 --retries 3 --retry-delay 2 --max-pages 3 --concurrent-summarizations 2
        """,
    )

    # Global options
    parser.add_argument(
        "--env",
        choices=["dev", "production"],
        default="dev",
        help="Environment mode: 'dev' (colored console) or 'production' (JSON logs)",
    )
    parser.add_argument(
        "--log-level",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        default="INFO",
        help="Logging level (default: INFO)",
    )

    # Add subcommands
    subparsers = parser.add_subparsers(
        dest="command", help="Command to execute", required=True
    )

    # Pipeline command (extract + download + parse + summarize)
    pipeline_parser = subparsers.add_parser(
        "pipeline",
        help="Run complete pipeline (extract + download + parse + summarize)",
    )
    pipeline_parser.add_argument(
        "--year",
        type=int,
        required=True,
        help="Year of documents to process (e.g., 2025)",
    )
    pipeline_parser.add_argument(
        "--concurrent",
        type=int,
        help=f"Number of concurrent downloads (default: {config.CONCURRENT_DOWNLOADS})",
    )
    pipeline_parser.add_argument(
        "--timeout",
        type=int,
        help=f"Download timeout in seconds (default: {config.DOWNLOAD_TIMEOUT})",
    )
    pipeline_parser.add_argument(
        "--retries",
        type=int,
        default=3,
        help="Maximum number of retry attempts for failed operations (default: 3)",
    )
    pipeline_parser.add_argument(
        "--retry-delay",
        type=int,
        default=0,
        help="Seconds to wait between retry attempts (default: 0, no wait)",
    )
    pipeline_parser.add_argument(
        "--max-pages",
        type=int,
        default=2,
        help="Maximum number of pages to extract from each PDF starting from page index 3 (default: 2)",
    )
    pipeline_parser.add_argument(
        "--concurrent-summarizations",
        type=int,
        default=1,
        help="Number of concurrent summarization tasks (default: 1)",
    )

    # Extract command
    extract_parser = subparsers.add_parser(
        "extract", help="Extract document metadata only"
    )
    extract_parser.add_argument(
        "--year",
        type=int,
        required=True,
        help="Year of documents to extract (e.g., 2025)",
    )

    # Download command
    download_parser = subparsers.add_parser(
        "download", help="Download documents only (requires extracted metadata)"
    )
    download_parser.add_argument(
        "--year",
        type=int,
        required=True,
        help="Year of documents to download (e.g., 2025)",
    )
    download_parser.add_argument(
        "--concurrent",
        type=int,
        help=f"Number of concurrent downloads (default: {config.CONCURRENT_DOWNLOADS})",
    )
    download_parser.add_argument(
        "--timeout",
        type=int,
        help=f"Download timeout in seconds (default: {config.DOWNLOAD_TIMEOUT})",
    )

    # Parse command
    parse_parser = subparsers.add_parser(
        "parse", help="Parse text from downloaded PDFs (requires downloaded documents)"
    )
    parse_parser.add_argument(
        "--year",
        type=int,
        required=True,
        help="Year of documents to parse (e.g., 2025)",
    )
    parse_parser.add_argument(
        "--max-pages",
        type=int,
        default=2,
        help="Maximum number of pages to extract from each PDF starting from page index 3 (default: 2)",
    )

    # Summarize command
    summarize_parser = subparsers.add_parser(
        "summarize",
        help="Summarize parsed documents using ChatGPT (requires parsed documents)",
    )
    summarize_parser.add_argument(
        "--year",
        type=int,
        required=True,
        help="Year of documents to summarize (e.g., 2025)",
    )
    summarize_parser.add_argument(
        "--concurrent-summarizations",
        type=int,
        default=1,
        help="Number of concurrent summarization tasks (default: 1)",
    )

    return parser


async def main_async(args: argparse.Namespace) -> int:
    """
    Main async entry point for CLI commands.

    Args:
        args: Parsed command line arguments

    Returns:
        Exit code (0 for success, 1 for error)
    """

    try:
        # Apply configuration overrides if provided
        if hasattr(args, "concurrent") and args.concurrent:
            config.CONCURRENT_DOWNLOADS = args.concurrent
            print(
                f"Configuration updated, concurrent_downloads={config.CONCURRENT_DOWNLOADS}"
            )

        if hasattr(args, "timeout") and args.timeout:
            config.DOWNLOAD_TIMEOUT = args.timeout
            print(f"Configuration updated, download_timeout={config.DOWNLOAD_TIMEOUT}")

        # Execute the requested command
        if args.command == "pipeline":
            max_retries = getattr(args, "retries", 3)
            retry_delay = getattr(args, "retry_delay", 0)
            max_pages = getattr(args, "max_pages", 2)
            concurrent_summarizations = getattr(args, "concurrent_summarizations", 1)
            await run_pipeline(
                args.year,
                max_retries=max_retries,
                retry_delay=retry_delay,
                max_pages=max_pages,
                concurrent_summarizations=concurrent_summarizations,
            )
        elif args.command == "extract":
            await extract(args.year)
        elif args.command == "download":
            await download_documents(args.year)
        elif args.command == "parse":
            max_pages = getattr(args, "max_pages", 2)
            await parse_documents(args.year, max_pages=max_pages)
        elif args.command == "summarize":
            concurrent_summarizations = getattr(args, "concurrent_summarizations", 1)
            await summarize_documents(args.year, concurrent_summarizations)
        else:
            print(f"Unknown command command={args.command}")
            return 1

        return 0

    except Exception as e:
        print(f"Fatal error {str(e)}")
        return 1


def main() -> None:
    """Main entry point for the CLI application."""
    parser = create_cli()
    args = parser.parse_args()

    # Run async main
    exit_code = asyncio.run(main_async(args))
    sys.exit(exit_code)


if __name__ == "__main__":
    main()
