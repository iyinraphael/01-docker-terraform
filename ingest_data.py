#!/usr/bin/env python
"""
Data Ingestion Script for NYC Green Taxi Data
Ingests taxi trip data and zone lookup data into PostgreSQL
"""

import os
import click
from pathlib import Path
from dotenv import load_dotenv
import pandas as pd
from sqlalchemy import create_engine
from sqlalchemy.types import Integer, Float, String, DateTime
from time import time

# Load environment variables from .env file
load_dotenv()


def get_database_engine(user, password, host, port, database):
    """Create SQLAlchemy engine for PostgreSQL connection"""
    connection_string = f'postgresql://{user}:{password}@{host}:{port}/{database}'
    return create_engine(connection_string)


def ingest_taxi_zones(csv_file, engine, table_name='taxi_zone'):
    """
    Ingest taxi zone lookup data from CSV to PostgreSQL

    Args:
        csv_file: Path to taxi_zone_lookup.csv
        engine: SQLAlchemy engine
        table_name: Name of the table in PostgreSQL
    """
    print(f"\n{'='*60}")
    print(f"Ingesting Taxi Zone Lookup Data")
    print(f"{'='*60}")

    # Read CSV
    print(f"Reading {csv_file}...")
    df = pd.read_csv(csv_file)

    print(f"Original columns: {df.columns.tolist()}")
    print(f"Total rows: {len(df)}")

    # Rename columns to snake_case
    rename_dict = {
        'LocationID': 'location_id',
        'Borough': 'borough',
        'Zone': 'zone',
        'service_zone': 'service_zone'
    }

    df = df.rename(columns=rename_dict)
    print(f"Renamed columns: {df.columns.tolist()}")

    # Define SQL dtypes
    sql_dtypes = {
        'location_id': Integer,
        'borough': String,
        'zone': String,
        'service_zone': String
    }

    # Insert to PostgreSQL
    print(f"Inserting data into '{table_name}' table...")
    t_start = time()

    df.to_sql(
        name=table_name,
        con=engine,
        if_exists='replace',
        index=False,
        dtype=sql_dtypes
    )

    t_end = time()
    print(f"✓ Inserted {len(df)} rows in {t_end - t_start:.2f} seconds")
    print(f"✓ Table '{table_name}' created successfully\n")


def ingest_green_taxi_data(parquet_file, engine, table_name='green_taxi_trips', chunk_size=100000):
    """
    Ingest green taxi trip data from Parquet to PostgreSQL

    Args:
        parquet_file: Path to green taxi parquet file
        engine: SQLAlchemy engine
        table_name: Name of the table in PostgreSQL
        chunk_size: Number of rows per chunk (for large files)
    """
    print(f"\n{'='*60}")
    print(f"Ingesting Green Taxi Trip Data")
    print(f"{'='*60}")

    # Read parquet file
    print(f"Reading {parquet_file}...")
    df = pd.read_parquet(parquet_file)

    print(f"Original columns: {df.columns.tolist()}")
    print(f"Total rows: {len(df):,}")

    # Rename columns to snake_case
    rename_dict = {
        "VendorID": "vendor_id",
        "lpep_pickup_datetime": "pickup_datetime",
        "lpep_dropoff_datetime": "dropoff_datetime",
        "store_and_fwd_flag": "store_and_fwd_flag",
        "RatecodeID": "rate_code_id",
        "PULocationID": "pickup_location_id",
        "DOLocationID": "dropoff_location_id",
        "passenger_count": "passenger_count",
        "trip_distance": "trip_distance",
        "fare_amount": "fare_amount",
        "extra": "extra",
        "mta_tax": "mta_tax",
        "tip_amount": "tip_amount",
        "tolls_amount": "tolls_amount",
        "ehail_fee": "ehail_fee",
        "improvement_surcharge": "improvement_surcharge",
        "total_amount": "total_amount",
        "payment_type": "payment_type",
        "trip_type": "trip_type",
        "congestion_surcharge": "congestion_surcharge",
    }

    # Only rename columns that exist
    existing_renames = {k: v for k, v in rename_dict.items() if k in df.columns}
    df = df.rename(columns=existing_renames)

    print(f"Renamed columns: {df.columns.tolist()}")

    # Convert datetime columns
    datetime_cols = ['pickup_datetime', 'dropoff_datetime']
    for col in datetime_cols:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col])

    # Define SQL dtypes
    sql_dtypes = {
        "vendor_id": Integer,
        "pickup_datetime": DateTime,
        "dropoff_datetime": DateTime,
        "store_and_fwd_flag": String(1),
        "rate_code_id": Float,
        "pickup_location_id": Integer,
        "dropoff_location_id": Integer,
        "passenger_count": Float,
        "trip_distance": Float,
        "fare_amount": Float,
        "extra": Float,
        "mta_tax": Float,
        "tip_amount": Float,
        "tolls_amount": Float,
        "ehail_fee": Float,
        "improvement_surcharge": Float,
        "total_amount": Float,
        "payment_type": Float,
        "trip_type": Float,
        "congestion_surcharge": Float,
    }

    # Filter dtypes to only existing columns
    sql_dtypes = {k: v for k, v in sql_dtypes.items() if k in df.columns}

    # Insert to PostgreSQL
    print(f"Inserting data into '{table_name}' table...")
    t_start = time()

    # Check if we need to chunk
    if len(df) > chunk_size:
        print(f"Large file detected. Inserting in chunks of {chunk_size:,} rows...")

        # Insert first chunk with replace
        chunk_start = 0
        chunk_end = min(chunk_size, len(df))

        df.iloc[chunk_start:chunk_end].to_sql(
            name=table_name,
            con=engine,
            if_exists='replace',
            index=False,
            dtype=sql_dtypes
        )
        print(f"  Inserted rows {chunk_start:,} - {chunk_end:,}")

        # Insert remaining chunks with append
        chunk_start = chunk_end
        while chunk_start < len(df):
            chunk_end = min(chunk_start + chunk_size, len(df))

            df.iloc[chunk_start:chunk_end].to_sql(
                name=table_name,
                con=engine,
                if_exists='append',
                index=False,
                dtype=sql_dtypes
            )
            print(f"  Inserted rows {chunk_start:,} - {chunk_end:,}")
            chunk_start = chunk_end
    else:
        # Small file - insert all at once
        df.to_sql(
            name=table_name,
            con=engine,
            if_exists='replace',
            index=False,
            dtype=sql_dtypes
        )

    t_end = time()
    print(f"✓ Inserted {len(df):,} rows in {t_end - t_start:.2f} seconds")
    print(f"✓ Table '{table_name}' created successfully\n")


@click.command()
@click.option('--user', default=lambda: os.getenv('POSTGRES_USER', 'postgres'), help='PostgreSQL user')
@click.option('--password', default=lambda: os.getenv('POSTGRES_PASSWORD', 'postgres'), help='PostgreSQL password')
@click.option('--host', default=lambda: os.getenv('POSTGRES_HOST', 'localhost'), help='PostgreSQL host')
@click.option('--port', default=lambda: os.getenv('POSTGRES_HOST_PORT', '5433'), help='PostgreSQL port (mapped from Docker)')
@click.option('--database', default=lambda: os.getenv('POSTGRES_DB', 'ny_taxi'), help='PostgreSQL database name')
@click.option('--data-dir', default='.', help='Directory containing data files')
@click.option('--taxi-zones-csv', default='taxi_zone_lookup.csv', help='Taxi zones CSV file')
@click.option('--green-taxi-parquet', default='green_tripdata_2025-11.parquet', help='Green taxi parquet file')
@click.option('--zones-table', default='taxi_zone', help='Name for taxi zones table')
@click.option('--trips-table', default='green_taxi_trips', help='Name for trips table')
@click.option('--chunk-size', default=100000, type=int, help='Chunk size for large files')
@click.option('--skip-zones', is_flag=True, help='Skip taxi zones ingestion')
@click.option('--skip-trips', is_flag=True, help='Skip trips ingestion')
def main(user, password, host, port, database, data_dir, taxi_zones_csv,
         green_taxi_parquet, zones_table, trips_table, chunk_size,
         skip_zones, skip_trips):
    """Ingest NYC Green Taxi data into PostgreSQL"""

    # Get data directory
    data_dir = Path(data_dir)

    # Create database engine
    click.echo(f"\nConnecting to PostgreSQL database...")
    click.echo(f"Host: {host}:{port}")
    click.echo(f"Database: {database}")
    click.echo(f"User: {user}")

    try:
        engine = get_database_engine(
            user=user,
            password=password,
            host=host,
            port=port,
            database=database
        )
        click.echo("✓ Connected successfully\n")
    except Exception as e:
        click.echo(f"✗ Failed to connect to database: {e}", err=True)
        raise click.Abort()

    # Ingest taxi zones
    if not skip_zones:
        zones_file = data_dir / taxi_zones_csv
        if zones_file.exists():
            try:
                ingest_taxi_zones(zones_file, engine, zones_table)
            except Exception as e:
                click.echo(f"✗ Error ingesting taxi zones: {e}", err=True)
                raise click.Abort()
        else:
            click.echo(f"Warning: Taxi zones file not found: {zones_file}", err=True)

    # Ingest green taxi trips
    if not skip_trips:
        trips_file = data_dir / green_taxi_parquet
        if trips_file.exists():
            try:
                ingest_green_taxi_data(trips_file, engine, trips_table, chunk_size)
            except Exception as e:
                click.echo(f"✗ Error ingesting green taxi trips: {e}", err=True)
                raise click.Abort()
        else:
            click.echo(f"Warning: Green taxi file not found: {trips_file}", err=True)

    click.echo(f"{'='*60}")
    click.echo(f"Data Ingestion Complete!")
    click.echo(f"{'='*60}\n")


if __name__ == "__main__":
    main()
