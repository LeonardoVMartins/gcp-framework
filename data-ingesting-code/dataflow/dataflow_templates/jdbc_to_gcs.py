import argparse
import logging

import apache_beam as beam
import pyarrow as pa
from apache_beam.io.jdbc import ReadFromJdbc
from apache_beam.io.parquetio import WriteToParquet
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.options.pipeline_options import SetupOptions

from apache_beam.typehints.schemas import LogicalType

@LogicalType.register_logical_type
class db_str(LogicalType):
    @classmethod
    def urn(cls):
        return "beam:logical_type:javasdk:v1"

    @classmethod
    def language_type(cls):
        return str

    def to_language_type(self, value):
        return str(value)

    def to_representation_type(self, value):
        return str(value)

def parse_jdbc_to_parquet(jdbc_output):
    fields = jdbc_output._fields
    parsed_jdbc = {}
    for column, field in enumerate(fields):
        parsed_jdbc[field] = jdbc_output[column] 
    return parsed_jdbc 


def run(args=None, save_main_session=True):

    parser: argparse.ArgumentParser = argparse.ArgumentParser()

    parser.add_argument(
            '--input_jdbc_url',
            dest='input_jdbc_url',
            default='jdbc:mysql://relational.fit.cvut.cz:3306/university',
            help='Input JDBC url'
    )
    parser.add_argument(
            '--input_jdbc_driver',
            dest='input_jdbc_driver',
            default='com.mysql.cj.jdbc.Driver',
            help='Input JDBC Driver'
    )
    parser.add_argument(
        '--input_jdbc_table',
        dest='input_jdbc_table',
        default='university.RA',
        help='Input JDBC Table'
    )
    parser.add_argument(
        '--input_jdbc_username',
        dest='input_jdbc_username',
        default='guest',
        help='Input JDBC username'
    )
    parser.add_argument(
        '--input_jdbc_password',
        dest='input_jdbc_password',
        default='relational',
        help='Input JDBC password'
    )
    parser.add_argument(
        '--jars',
        dest='jars',
        default='jars/mysql-connector-java-8.0.30.jar',
        help='Required JAR files (comma separated)'
    )
    parser.add_argument(
        '--output_mode',
        dest='output_mode',
        default='overwrite',
        help='Output mode (overwrite|append)'
    )
    parser.add_argument(
        '--output_format',
        dest='output_format',
        default='parquet',
        help='output_format (parquet|avro|orc|csv|json)'
    )

    known_args: argparse.Namespace
    known_args, pipeline_args = parser.parse_known_args(args)
    
    input_jdbc_url: str = known_args.input_jdbc_url
    input_jdbc_driver: str = known_args.input_jdbc_driver
    input_jdbc_table: str = known_args.input_jdbc_table
    input_jdbc_username: str = known_args.input_jdbc_username
    input_jdbc_password: str = known_args.input_jdbc_password
    jars: str = known_args.jars
    output_mode: str = known_args.output_mode
    output_format: str = known_args.output_format

    pipeline_options = PipelineOptions(pipeline_args)

    with beam.Pipeline(options=pipeline_options) as pipeline:
      jdbc_data = (
          pipeline
          | 'Read from jdbc' >> ReadFromJdbc(
              table_name=input_jdbc_table,
              driver_class_name=input_jdbc_driver,
              jdbc_url=input_jdbc_url,
              username=input_jdbc_username,
              password=input_jdbc_password,
              classpath=[jars])
          )
      
      if output_format == "parquet":  

          (
          jdbc_data  
          | 'Parse JDBC to Parquet' >> beam.Map(parse_jdbc_to_parquet)
          | 'Write to Parquet' >> WriteToParquet(
              'gs://gcp-fwk-raw/teste.parquet',
              pa.schema(
                  [
                      ('capability', pa.string()),
                      ('prof_id', pa.int64()),
                      ('student_id', pa.int64()),
                      ('salary', pa.string())
                  ])
              )
          )
         

          

if __name__ == '__main__':
  logging.getLogger().setLevel(logging.INFO)
  run()
