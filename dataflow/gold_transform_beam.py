import argparse
import logging
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.io.gcp.bigquery import ReadFromBigQuery, WriteToBigQuery

def format_row(row):
    """
    Business Logic: Calculate total sales and metadata.
    """
    try:
        total_value = float(row.get('value', 0)) * 1.1 # Apply 10% tax/markup
        return {
            'id': row.get('id'),
            'total_sales': total_value,
            'processed_at': beam.window.TimestampedValue.now().to_utc_datetime().isoformat(),
            'category': 'PREMIUM' if total_value > 1000 else 'REGULAR'
        }
    except Exception as e:
        logging.error(f"Error processing row {row}: {e}")
        return None

def run(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument('--input_table', required=True, help='BigQuery table to read from')
    parser.add_argument('--output_table', required=True, help='BigQuery table to write to')
    args, beam_args = parser.parse_known_args(argv)

    options = PipelineOptions(beam_args)
    
    with beam.Pipeline(options=options) as p:
        (
            p 
            | "ReadFromSilver" >> ReadFromBigQuery(table=args.input_table, use_standard_sql=True)
            | "TransformBusinessLogic" >> beam.Map(format_row)
            | "FilterErrors" >> beam.Filter(lambda x: x is not None)
            | "WriteToGold" >> WriteToBigQuery(
                table=args.output_table,
                schema='id:STRING, total_sales:FLOAT, processed_at:TIMESTAMP, category:STRING',
                create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND
            )
        )

if __name__ == '__main__':
    logging.getLogger().setLevel(logging.INFO)
    run()
