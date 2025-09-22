"""Auto-generated from Create Power BI Project From TWB File.ipynb"""

from io import StringIO
from python_scripts.config_loader import load_config
from azure_blob_logger import get_migration_and_summary_loggers
from azure.storage.filedatalake import DataLakeServiceClient

def main():

    import os
    import xml.etree.ElementTree as ET
    import csv
    import re
    import shutil
    import fnmatch
    import uuid
    import pandas as pd
    import time 
    import json
    import stat
    import logging
    from datetime import datetime
    from typing import Optional
    from pathlib import Path
    from io import StringIO
    

    from azure.storage.blob import BlobServiceClient, ContentSettings
    from azure.identity import DefaultAzureCredential
    from azure.ai.projects import AIProjectClient
    from azure.ai.agents.models import MessageRole

    # Load configuration from config.yaml
    config = load_config()
    today_str = datetime.now().strftime('%Y-%m-%d')

    # Use config values instead of hardcoded paths/names
    INPUT_PATH = config["paths"]["input_path"]
    TEMPLATE_PATH = config["paths"]["azure_template_path"]
    METADATA_PATH = f'{config["paths"]["azure_metadata_path"]}/{config["report"]["type"]}/{config["report"]["name"]}'
    # LOG_PATH = f'{config["paths"]["log_path"]}/{config["report"]["type"]}/{today_str}/{config["report"]["name"]}'
    OUTPUT_PATH = f'{config["paths"]["azure_output_path"]}/{config["report"]["type"]}/{config["report"]["name"]}'
    REPORT_TYPE = config["report"]["type"]
    REPORT_NAME = config["report"]["name"]
    REPORT_NAME_WITH_EXT = REPORT_NAME + ".twb" if REPORT_TYPE == "Tableau" else ".qvf"
    REPORT_FILE_PATH = f"{INPUT_PATH}/{REPORT_TYPE}/{REPORT_NAME_WITH_EXT}"
    PROJECT_ENDPOINT = config["ai"]["project_endpoint"]
    AGENT_ID = config["ai"]["agent_id"]

    KEY_VAULT_NAME = config["azure"]["key_vault_name"]
    SECRET_NAME = config["azure"]["secret_name"]
    CONTAINER_NAME = config["azure"]["container_name"]

    # Get loggers with 2-second auto-flush interval
    migration_logger, summary_logger, container_client = get_migration_and_summary_loggers(
        key_vault_name=KEY_VAULT_NAME, 
        secret_name=SECRET_NAME, 
        container_name=CONTAINER_NAME, 
        flush_interval=0)

    summary_logger.info(f"Migration started...")
    migration_logger.info('Model Migration process started.')

    def extract_connections(twb_file, output_path):
        migration_logger.info(f"Extracting Connection Names from TWB file: {twb_file}")
        try:
            # Parse the TWB XML
            tree = ET.parse(twb_file)
            root = tree.getroot()
            output_csv = f"{output_path}/Connections.csv"

            rows = []

            # Loop through each datasource
            for datasource in root.findall(".//datasource"):
                datasource_caption = datasource.get("caption", "")
                datasource_name = datasource.get("name", "")
                
                # Look for connection -> named-connections -> named-connection
                for connection in datasource.findall(".//connection"):
                    for named_conn in connection.findall(".//named-connection"):
                        named_connection_name = named_conn.get("name", "")
                        
                        # Extract inner connection attributes
                        inner_conn = named_conn.find("connection")
                        if inner_conn is not None:
                            conn_class = inner_conn.get("class", "")
                            conn_dbname = inner_conn.get("dbname", "")
                            conn_one_time_sql = inner_conn.get("one-time-sql", "")
                            conn_server = inner_conn.get("server", "")
                            
                            rows.append([
                                datasource_name,
                                datasource_caption,
                                named_connection_name,
                                conn_class,
                                conn_server,
                                conn_dbname,
                                conn_one_time_sql
                            ])

            # --- Write CSV to in-memory string ---
            output = StringIO()
            writer = csv.writer(output)
            writer.writerow(["DataSourceID", "DataSourceName", "ConnectionID", "ConnectionType", "ServerName", "DatabaseName", "InitialSQL"])
            writer.writerows(rows)

            # --- Upload CSV content to Blob ---
            container_client.upload_blob(output_csv, output.getvalue(), overwrite=True)
            # print(f"✅ CSV uploaded directly to blob: {output_csv}")

            migration_logger.info(f"Extracted {len(rows)} connections. Saved to {output_csv}")
        
        except Exception as e:
            migration_logger.error(f"Error extracting connections: {e}")
        

    # Helper to clean/extract Schema and TableName from object-id
    def extract_tables(twb_file, output_path):
        migration_logger.info(f"Extracting Table Names from TWB file: {twb_file}")
        try:
            # Parse the TWB XML
            tree = ET.parse(twb_file)
            root = tree.getroot()
            output_csv = f"{output_path}/Tables.csv"

            rows = []

            # Loop through each datasource
            for datasource in root.findall(".//datasource"):
                datasource_name = datasource.get("name", "")
                
                # Loop through objects under object-graph
                for obj_graph in datasource.findall(".//object-graph"):
                    for obj in obj_graph.findall(".//object"):
                        object_caption = obj.get("caption", "")
                        object_id = obj.get("id", "")
                        
                        # Only properties with context=''
                        for prop in obj.findall("properties"):
                            if prop.get("context") == "":
                                relation = prop.find("relation")
                                if relation is not None:
                                    relation_connection = relation.get("connection", "")
                                    relation_name = relation.get("name", "")
                                    relation_table = relation.get("table", "")
                                    relation_type = relation.get("type", "")
                                    # Optional: Custom SQL query inside <relation>
                                    custom_sql = relation.text.strip() if relation.text else ""
                                    sql_single_line = custom_sql.replace("\r\n", "#(cr)#(lf)").replace("\n", "#(cr)#(lf)").replace("\r", "#(cr)#(lf)")

                                    # Split [Schema].[Table] into Schema and Table
                                    match = re.match(r"\[(.*?)\]\.\[(.*?)\]", relation_table)
                                    if match:
                                        schema = match.group(1)
                                        table = match.group(2)
                                    else:
                                        schema = ""
                                        table = relation_table  # fallback if pattern not match
                                    
                                    rows.append([
                                        datasource_name,
                                        # object_caption,
                                        object_id,
                                        relation_connection,
                                        object_caption, ##relation_name,
                                        schema,
                                        table,
                                        relation_type,
                                        sql_single_line
                                    ])

            # --- Write CSV to in-memory string ---
            output = StringIO()
            writer = csv.writer(output)
            writer.writerow(["DataSourceID", "TableID", "ConnectionID", "PresentationTableName", "SchemaName", "TableName", "TableType", "CustomSQL"])
            writer.writerows(rows)

            # --- Upload CSV content to Blob ---
            container_client.upload_blob(output_csv, output.getvalue(), overwrite=True)
            # print(f"✅ CSV uploaded directly to blob: {output_csv}")
            row_count = len(rows)
            migration_logger.info(f"Extracted {len(rows)} tables. Saved to {output_csv}")
            return row_count
        except Exception as e:
            migration_logger.error(f"Error extracting tables: {e}")

    def extract_custom_sql(twb_file, output_path):
        """
        Extracts all custom SQL queries from a Tableau .twb file.
        Returns a list of tuples: (datasource_name, custom_sql_query)
        """
        migration_logger.info(f"Parsing XML for custom SQL queries: {twb_file}")
        try:
            tree = ET.parse(twb_file)
            root = tree.getroot()
            output_csv = f"{output_path}/CustomSQL.csv"
            custom_sql_queries = []

            for datasource in root.findall(".//datasource"):
                datasource_name = datasource.get("name")
                for relation in datasource.findall(".//relation"):
                    relation_type = relation.get("type")
                    if relation_type == "text":
                        inline_tag = relation.find("inline")
                        if inline_tag is not None and inline_tag.text:
                            sql = inline_tag.text.strip()
                            # Replace line breaks with #(cr)#(lf)
                            sql_single_line = sql.replace("\r\n", "#(cr)#(lf)").replace("\n", "#(cr)#(lf)").replace("\r", "#(cr)#(lf)")
                            custom_sql_queries.append((datasource_name, sql_single_line))
                        elif relation.text and relation.text.strip():
                            sql = relation.text.strip()
                            # Replace line breaks with #(cr)#(lf)
                            sql_single_line = sql.replace("\r\n", "#(cr)#(lf)").replace("\n", "#(cr)#(lf)").replace("\r", "#(cr)#(lf)")
                            custom_sql_queries.append((datasource_name, sql_single_line))

                unique_records = []
                seen_unique_records = set()

                for sublist in custom_sql_queries:
                    t = tuple(sublist)  # convert inner list to tuple
                    if t not in seen_unique_records:
                        seen_unique_records.add(t)
                        unique_records.append(sublist)

            # Write directly to CSV
            header = ["Datasource", "CustomSQL"]
            output = StringIO()
            writer = csv.writer(output)
            writer.writerow(header)
            writer.writerows(unique_records)

            # --- Upload CSV content to Blob ---
            container_client.upload_blob(output_csv, output.getvalue(), overwrite=True)
            # print(f"✅ CSV uploaded directly to blob: {output_csv}")

            migration_logger.info(f"Extracted {len(unique_records)} Custom SQL queries. Saved to {output_csv}")
        except Exception as e:
            migration_logger.error(f"Error extracting custom SQL: {e}")

    def extract_table_columns(twb_file, output_path):
        migration_logger.info(f"Extracting Table Columns from TWB file: {twb_file}")
        try:
            # Parse XML
            tree = ET.parse(twb_file)
            root = tree.getroot()
            records = []
            output_csv = f"{output_path}/TableColumns.csv"
            
            # Namespace handling (if needed)
            ns = {}
            # Find all metadata-records
            column_metadata = root.findall(".//datasources/datasource/connection/metadata-records/metadata-record", ns)
            
            for rec in column_metadata:
                object_id = rec.findtext("object-id", "").strip('[]')
                parent_name = rec.findtext("parent-name", "").strip('[]')
                remote_name = rec.findtext("remote-name", "")
                local_type = rec.findtext("local-type", "")
                aggregation = rec.findtext("aggregation", "")

                # local_name = rec.findtext("local-name", "")
                # remote_type = rec.findtext("remote-type", "")
                # precision = rec.findtext("precision", "")
                # scale = rec.findtext("scale", "")
                # width = rec.findtext("width", "")
                # contains_null = rec.findtext("contains-null", "")
                
                # Collation (optional)
                # collation_elem = rec.find("collation")
                # collation = collation_elem.get("name") if collation_elem is not None else ""
                
                # Attributes (debug info)
                # attributes = []
                # for attr in rec.findall("attributes/attribute"):
                #     name = attr.get("name")
                #     value = attr.text
                #     attributes.append(f"{name}={value}")
                # attributes_str = "; ".join(attributes)
                
                # Object ID

                records.append([
                    object_id,
                    parent_name,
                    remote_name,
                    local_type,
                    aggregation
                ])


            # Write directly to CSV
            header = ["TableID", "TableName", "ColumnName", "DataType", "Aggregation"]
            output = StringIO()
            writer = csv.writer(output)
            writer.writerow(header)
            writer.writerows(records)
            
            # --- Upload CSV content to Blob ---
            container_client.upload_blob(output_csv, output.getvalue(), overwrite=True)
            # print(f"✅ CSV uploaded directly to blob: {output_csv}")
                         
            col_count = len(records)
            migration_logger.info(f"Extracted {len(records)} table columns. Saved to {output_csv}")
            return col_count 
        except Exception as e:
            migration_logger.error(f"Error extracting table columns: {e}")

    def extract_calculated_fields(twb_file, output_path):
        migration_logger.info(f"Extracting Calculated Fields from TWB file: {twb_file}")
        try:
            tree = ET.parse(twb_file)
            root = tree.getroot()
            output_csv = f"{output_path}/CalculatedFields.csv"

            ns = {"user": "http://www.tableausoftware.com/xml/user"}
            name_to_caption = {}
            rows = []

            # --- First pass: build lookup of internal names → captions ---
            for col in root.findall(".//column", ns):
                calc = col.find("calculation", ns)
                if calc is not None:
                    internal_name = col.attrib.get("name")
                    caption = col.attrib.get("caption") or internal_name
                    clean_internal = internal_name.strip("[]")
                    clean_caption = caption.strip("[]")
                    name_to_caption[clean_internal] = clean_caption

            # --- Second pass: extract and replace formulas ---
            for ds in root.findall(".//datasource", ns):
                datasource_caption = ds.attrib.get("caption", ds.attrib.get("name", "Unknown"))

                for col in ds.findall(".//column", ns):
                    calc = col.find("calculation", ns)
                    if calc is not None:
                        internal_name = col.attrib.get("name").strip("[]")
                        caption = col.attrib.get("caption") or internal_name
                        formula = calc.attrib.get("formula")
                        role = col.attrib.get("role")
                        col_type = col.attrib.get("type")

                        fmt = col.find("default-format", ns)
                        default_format = fmt.attrib.get("format") if fmt is not None else None

                        # Replace internal names with captions in formula
                        def replace_match(match):
                            token = match.group(1)
                            return f"[{name_to_caption.get(token, token)}]"

                        formula_readable = (
                            re.sub(r"\[([^\]]+)\]", replace_match, formula) if formula else None
                        )

                        rows.append((
                            # datasource_caption,
                            internal_name,
                            caption,
                            formula_readable,
                            role,
                            col_type
                            # default_format
                        ))

            # --- Remove duplicates ---
            unique_rows = list(set(rows))

            output = StringIO()
            writer = csv.writer(output)
            writer.writerow([
                # "TableName",
                "CalculationID",
                "CalculationName",
                "Expression",
                "Role",
                "Type"
                # "Default Format"
            ])
            writer.writerows(unique_rows)

            # --- Upload CSV content to Blob ---
            container_client.upload_blob(output_csv, output.getvalue(), overwrite=True)
            # print(f"✅ CSV uploaded directly to blob: {output_csv}")

            cal_count = len(unique_rows)
            migration_logger.info(f"Extracted {len(unique_rows)} calculated fields. Saved to {output_csv}")
            return cal_count
        except Exception as e:
            migration_logger.error(f"Error extracting calculated fields: {e}")

    def clean_bracketed_name(op: Optional[str]) -> Optional[str]:
        """Normalize bracketed token:
        - turn '[AddressID (Address)]' -> '[AddressID]'
        - turn '[SalesOrderHeader].[AccountNumber]' -> '[AccountNumber]'
        - if None -> None
        """
        if not op:
            return None

        op = op.strip()
        # If it contains a dot (table.column), take last segment
        if '.' in op:
            last = op.split('.')[-1].strip()
            m = re.match(r'^\[([^\]]+)\]$', last)
            if m:
                return f'[{m.group(1)}]'
            return last

        # If single bracket with optional parenthetical: capture base name
        m = re.match(r'^\[([^\]]+?)(?:\s*\([^\)]+\))?\]$', op)
        if m:
            return f'[{m.group(1)}]'

        # fallback: return trimmed token
        return op

    def resolve_column(op: Optional[str], map_dict: dict) -> Optional[str]:
        """Resolve an op token to a cleaned bracketed column name, preferring mapped remote names."""
        if not op:
            return None

        # try exact map lookup first
        if op in map_dict:
            remote = map_dict[op]  # e.g. '[SalesOrderHeader].[AccountNumber]' or '[SalesLT].[SalesOrderHeader].[AccountNumber]'
            return clean_bracketed_name(remote)

        # try cleaned key lookup (remove parenthetical)
        cleaned_key = clean_bracketed_name(op)
        if cleaned_key in map_dict:
            remote = map_dict[cleaned_key]
            return clean_bracketed_name(remote)

        # try without brackets (some map keys might be unbracketed) 
        bare = re.sub(r'^\[|\]$', '', op or '')
        if bare in map_dict:
            return clean_bracketed_name(map_dict[bare])

        # fallback: just return cleaned op (removes the ' (Table)' suffix if present)
        return cleaned_key

    def extract_relationships_with_remote_columns(twb_file, output_path):
        migration_logger.info(f"Extracting Relationships from TWB file: {twb_file}")

        try:
            tree = ET.parse(twb_file)
            root = tree.getroot()
            output_csv = f"{output_path}/Relationships.csv"

            rows = []
            # Iterate datasources
            for ds in root.findall(".//datasource"):
                datasource_caption = ds.attrib.get("caption", ds.attrib.get("name", "Unknown"))

                # Build map dict from <cols><map key=.. value=.. />
                map_dict = {}
                cols_tag = ds.find(".//cols")
                if cols_tag is not None:
                    for m in cols_tag.findall("map"):
                        key = m.attrib.get("key")
                        val = m.attrib.get("value")
                        if key and val:
                            map_dict[key] = val
                            # also store cleaned key variant to help lookups
                            map_dict[clean_bracketed_name(key)] = val

                # Build object-id -> full table name lookup (from object's relation under properties)
                object_map = {}
                for obj in ds.findall(".//object-graph/objects/object"):
                    obj_id = obj.attrib.get("id")
                    # prefer the relation in properties context ''
                    rel = obj.find("./properties/relation")
                    if rel is None:
                        # fallback: any relation under object
                        rel = obj.find(".//relation")
                    table_name = rel.attrib.get("table") if rel is not None else obj.attrib.get("caption")
                    object_map[obj_id] = table_name

                # Walk relationships
                for rel in ds.findall(".//object-graph/relationships/relationship"):
                    # endpoints
                    first_ep = rel.find("./first-end-point")
                    second_ep = rel.find("./second-end-point")
                    left_obj = first_ep.get("object-id") if first_ep is not None else None
                    right_obj = second_ep.get("object-id") if second_ep is not None else None
                    left_table = object_map.get(left_obj, left_obj)
                    right_table = object_map.get(right_obj, right_obj)

                    # nested expressions: the actual key expressions sit under expression/expression
                    exprs = rel.findall("./expression/expression")
                    left_raw = exprs[0].attrib.get("op") if len(exprs) > 0 else None
                    right_raw = exprs[1].attrib.get("op") if len(exprs) > 1 else None

                    # Resolve to remote column or clean bracketed name
                    left_col = resolve_column(left_raw, map_dict)
                    right_col = resolve_column(right_raw, map_dict)

                    # Get Table IDs
                    left_table_id = first_ep.attrib.get("object-id")
                    right_table_id = second_ep.attrib.get("object-id")

                    # Determine cardinality
                    left_unique = first_ep is not None and (
                        first_ep.attrib.get("unique-key") == "true" or first_ep.attrib.get("is-db-set-unique-key") == "true"
                    )
                    right_unique = second_ep is not None and (
                        second_ep.attrib.get("unique-key") == "true" or second_ep.attrib.get("is-db-set-unique-key") == "true"
                    )

                    if left_unique and right_unique:
                        cardinality = "one-to-one"
                    elif left_unique and not right_unique:
                        cardinality = "one-to-many"
                    elif not left_unique and right_unique:
                        cardinality = "many-to-one"
                    else:
                        cardinality = "many-to-many"

                    rows.append([
                        datasource_caption,
                        left_table_id,
                        right_table_id,
                        left_table,
                        right_table,
                        left_col,
                        right_col,
                        cardinality
                    ])

            # write CSV
            output = StringIO()
            writer = csv.writer(output)
            writer.writerow(["DataSourceCaption", "LeftTableID", "RightTableID", "LeftTable", "RightTable", "LeftColumn", "RightColumn", "Cardinality"])
            writer.writerows(rows)

            # --- Upload CSV content to Blob ---
            container_client.upload_blob(output_csv, output.getvalue(), overwrite=True)
            # print(f"✅ CSV uploaded directly to blob: {output_csv}")

            rel_count = len(rows)
            migration_logger.info(f"Extracted {rel_count} relationships. Saved to {output_csv}")
            return rel_count
        except Exception as e:
            migration_logger.error(f"Error extracting relationships: {e}")

    def extract_parameters(twb_file, output_path):
        migration_logger.info(f"Extracting Parameters from TWB file: {twb_file}")
        try:
            tree = ET.parse(twb_file)
            root = tree.getroot()
            output_csv = f"{output_path}/Parameters.csv"

            tree = ET.parse(twb_file)
            root = tree.getroot()

            parameters_list = []

            # Find the datasource named 'Parameters'
            for datasource in root.findall(".//datasource[@name='Parameters']"):
                for column in datasource.findall('column'):
                    name = column.get('name').strip('[]')
                    caption = column.get('caption').strip('[]')
                    datatype = column.get('datatype')
                    domain_type = column.get('param-domain-type')
                    default_value = column.get('value')

                    # If range exists
                    range_tag = column.find('range')
                    if range_tag is not None:
                        range_min = range_tag.get('min')
                        range_max = range_tag.get('max')
                    else:
                        range_min = ''
                        range_max = ''

                    # If list members exist
                    members_tag = column.find('members')
                    if members_tag is not None:
                        # Join members into a single string separated by semicolon
                        members = '; '.join([m.get('value') for m in members_tag.findall('member')])
                    else:
                        members = ''

                    parameters_list.append([name, caption, datatype, domain_type, default_value, range_min, range_max, members])

            # Write to CSV
            csv_columns = ['ParameterID', 'ParameterName', 'DataType', 'DomainType', 'DefaultValue', 'RangeMin', 'RangeMax', 'Members']

            output = StringIO()
            writer = csv.writer(output)
            writer.writerow(csv_columns)
            for param in parameters_list:
                writer.writerow(param)

            # --- Upload CSV content to Blob ---
            container_client.upload_blob(output_csv, output.getvalue(), overwrite=True)
            # print(f"✅ CSV uploaded directly to blob: {output_csv}")

            migration_logger.info(f"Extracted {len(parameters_list)} parameters. Saved to {output_csv}")
        except Exception as e:
            migration_logger.error(f"Error extracting parameters: {e}")

    def extract_worksheets(twb_file, output_path):
        migration_logger.info(f"Extracting Worksheets from TWB file: {twb_file}")
        try:
            tree = ET.parse(twb_file)
            root = tree.getroot()
            output_csv = f"{output_path}/Worksheets.csv"

            tree = ET.parse(twb_file)
            root = tree.getroot()
            
            worksheets = []

            # Iterate through all worksheet tags
            for worksheet in root.findall(".//worksheet"):
                ws = {}
                simple_id_tag = worksheet.find('simple-id')
                ws['WorksheetID'] = simple_id_tag.get('uuid') if simple_id_tag is not None else ''
                ws['WorksheetName'] = worksheet.get('name')
                worksheets.append(ws)

            # Write to CSV
            csv_columns = ['WorksheetID', 'WorksheetName']
            output = StringIO()
            writer = csv.writer(output)
            writer = csv.DictWriter(output, fieldnames=csv_columns) ###****Check Madhu
            writer.writeheader()
            for ws in worksheets:
                writer.writerow(ws)

            # --- Upload CSV content to Blob ---
            container_client.upload_blob(output_csv, output.getvalue(), overwrite=True)
            # print(f"✅ CSV uploaded directly to blob: {output_csv}")

            worksheets_count = len(worksheets)
            migration_logger.info(f"Extracted {worksheets_count} worksheets. Saved to {output_csv}")
            return worksheets_count
        except Exception as e:
            migration_logger.error(f"Error extracting worksheets: {e}")

    ############### Main Metadata Extraction Call #################
    def generate_metadata(report_file_path, metadata_path):
        extract_connections(report_file_path, metadata_path)
        row_count = extract_tables(report_file_path, metadata_path)
        col_count = extract_table_columns(report_file_path, metadata_path)
        cal_count = extract_calculated_fields(report_file_path, metadata_path)
        rel_count = extract_relationships_with_remote_columns(report_file_path, metadata_path)
        extract_parameters(report_file_path, metadata_path)
        worksheets_count = extract_worksheets(report_file_path, metadata_path)
        return row_count, col_count, cal_count, rel_count, worksheets_count
    ############### End of Metadata Extraction Call #################

    # -------------- Create Power BI Project Files --------------------
    # PENDING: Implement Azure Blob copy of template files instead of local filesystem copy

    TYPE_MAPPING = {
        "Text": "string",
        "string": "string",
        "Numeric": "decimal",
        "Integer": "int64",
        "integer": "int64",
        "Date": "dateTime",
        "datetime": "dateTime",
        "Time": "time",
        "Timestamp": "datetime",
        "boolean": "boolean",
        "real": "decimal"
    }
    
    def create_powerbi_project(input_folder, output_folder):
        # Copy template files into new folder and rename all the files and folders
        migration_logger.info(f"Creating Power BI project in: {output_folder}")
        try:
            # Delete output_folder if it exists
            from azure.keyvault.secrets import SecretClient
            key_vault_url = f"https://{KEY_VAULT_NAME}.vault.azure.net/"
            secret_name = SECRET_NAME
            credential = DefaultAzureCredential()
            secret_client = SecretClient(vault_url=key_vault_url, credential=credential)
            adls_connection_string = secret_client.get_secret(secret_name).value

            service_client = DataLakeServiceClient.from_connection_string(adls_connection_string)
            file_system_client = service_client.get_file_system_client(file_system=CONTAINER_NAME)

            try:
                dir_client = file_system_client.get_directory_client(output_folder)
                if dir_client.exists():
                    # print(f"Deleting existing output folder: {output_folder}")
                    dir_client.delete_directory()
            except Exception as e:
                # print(f"Warning: Could not check/delete output folder: {e}")
                migration_logger.error(f"Error: Could not check/delete output folder: {e}")
            # List all files in source directory recursively
            paths = file_system_client.get_paths(path=input_folder, recursive=True)
            
            for path in paths:
                if path.is_directory:
                    continue  # skip directories
                source_file_path = path.name
                # Compute destination file path
                dest_file_path = source_file_path.replace(input_folder, output_folder, 1)

                source_file_client = file_system_client.get_file_client(source_file_path)
                dest_file_client = file_system_client.get_file_client(dest_file_path)

                # Read source file content
                download = source_file_client.download_file()
                file_data = download.readall()

                # Create destination directories if needed
                dest_dir_path = "/".join(dest_file_path.split("/")[:-1])
                if dest_dir_path:
                    dir_client = file_system_client.get_directory_client(dest_dir_path)
                    try:
                        dir_client.create_directory()
                    except Exception as e:
                        if "already exists" not in str(e):
                            raise

                # Upload to destination (overwrite if exists)
                dest_file_client.upload_data(file_data, overwrite=True)

            migration_logger.info(f"Copied {input_folder} -> {output_folder}")

        except Exception as e:
            migration_logger.error(f"Error copying template files: {e}")


    def create_database_file(report_directory, compatibility_level):
        migration_logger.info(f"Creating database.tmdl in: {report_directory}")
        try:
            tmdl_file_path = f'{report_directory}/TemplateReport.SemanticModel/definition/database.tmdl'

            # Prepare TMDL content
            content = []
            # content.append(f"database '{report_name}'\n")  # if you want dynamic name
            content.append("database TemplateReport\n")
            content.append(f"	compatibilityLevel: {compatibility_level}\n")
            tmdl_text = "".join(content)

            # Upload to blob
            blob_client = container_client.get_blob_client(tmdl_file_path)
            blob_client.upload_blob(tmdl_text, overwrite=True)

            migration_logger.info(f"Created database.tmdl file: {tmdl_file_path}")
        except Exception as e:
            migration_logger.error(f"Error creating database.tmdl: {e}")

    def create_table_files(metadata_directory, report_directory):
        migration_logger.info(f"Creating table .tmdl files in: {report_directory}/TemplateReport.SemanticModel/tables/")
        try:
            tables = {}
            connections_csv_file = metadata_directory + '/Connections.csv'
            table_csv_file = metadata_directory + '/Tables.csv'
            columns_csv_file = metadata_directory + '/TableColumns.csv'

            # Get file client for the blob/file
            file_client = container_client.get_blob_client(connections_csv_file)
            # Download the file content
            download = file_client.download_blob()
            csv_content = download.readall().decode('utf-8')
            # Parse CSV from string
            reader_conn = csv.DictReader(StringIO(csv_content))
            rows_conn = list(reader_conn)

            file_client = container_client.get_blob_client(table_csv_file)
            download = file_client.download_blob()
            csv_content = download.readall().decode('utf-8')
            reader_table = csv.DictReader(StringIO(csv_content))
            rows_table = list(reader_table)

            file_client = container_client.get_blob_client(columns_csv_file)
            download = file_client.download_blob()
            csv_content = download.readall().decode('utf-8')
            reader_columns = csv.DictReader(StringIO(csv_content))
            rows_columns = list(reader_columns)

            # print("rows_table", rows_table)
            # rows_table [{'DataSourceID': 'federated.1lbhjox1trszhc16vfrnw081qevh', 'TableID': 'Address (SalesLT.Address)_AAFA9EB605554B69B6CEDE84FEA1881C', 'ConnectionID': 'azure_sqldb.01lrtjm1pdl3uy16yoyyt1sf0pa9', 'PresentationTableName': 'Address', 'SchemaName': 'SalesLT', 'TableName': 'Address', 'TableType': 'table', 'CustomSQL': ''}, {'DataSourceID': 'federated.1lbhjox1trszhc16vfrnw081qevh', 'TableID': 'Customer (SalesLT.Customer)_C300D610ABE6454EAEE7553CD01C0282', 'ConnectionID': 'azure_sqldb.01lrtjm1pdl3uy16yoyyt1sf0pa9', 'PresentationTableName': 'Customer', 'SchemaName': 'SalesLT', 'TableName': 'Customer', 'TableType': 'table', 'CustomSQL': ''}, {'DataSourceID': 'federated.1lbhjox1trszhc16vfrnw081qevh', 'TableID': 'CustomerAddress (SalesLT.CustomerAddress)_1FD0F0C15B844CDEA0EE60F8D3984AA7', 'ConnectionID': 'azure_sqldb.01lrtjm1pdl3uy16yoyyt1sf0pa9', 'PresentationTableName': 'CustomerAddress', 'SchemaName': 'SalesLT', 'TableName': 'CustomerAddress', 'TableType': 'table', 'CustomSQL': ''}, {'DataSourceID': 'federated.1lbhjox1trszhc16vfrnw081qevh', 'TableID': 'Product (SalesLT.Product)_A2E0CC90AC4B46A8B80BB995741F1341', 'ConnectionID': 'azure_sqldb.01lrtjm1pdl3uy16yoyyt1sf0pa9', 'PresentationTableName': 'Product', 'SchemaName': 'SalesLT', 'TableName': 'Product', 'TableType': 'table', 'CustomSQL': ''}, {'DataSourceID': 'federated.1lbhjox1trszhc16vfrnw081qevh', 'TableID': 'ProductCategory (SalesLT.ProductCategory)_F0309C97C6A14A34A22FC0E93A963A41', 'ConnectionID': 'azure_sqldb.01lrtjm1pdl3uy16yoyyt1sf0pa9', 'PresentationTableName': 'ProductCategory', 'SchemaName': 'SalesLT', 'TableName': 'ProductCategory', 'TableType': 'table', 'CustomSQL': ''}, {'DataSourceID': 'federated.1lbhjox1trszhc16vfrnw081qevh', 'TableID': 'SalesOrderDetail (SalesLT.SalesOrderDetail)_C590C06B732C46C6A287A620CA51058A', 'ConnectionID': 'azure_sqldb.01lrtjm1pdl3uy16yoyyt1sf0pa9', 'PresentationTableName': 'SalesOrderDetail', 'SchemaName': 'SalesLT', 'TableName': 'SalesOrderDetail', 'TableType': 'table', 'CustomSQL': ''}, {'DataSourceID': 'federated.1lbhjox1trszhc16vfrnw081qevh', 'TableID': 'SalesOrderHeader (SalesLT.SalesOrderHeader)_2B97B89F8A5F46A99C109317B478DF90', 'ConnectionID': 'azure_sqldb.01lrtjm1pdl3uy16yoyyt1sf0pa9', 'PresentationTableName': 'SalesOrderHeader', 'SchemaName': 'SalesLT', 'TableName': 'SalesOrderHeader', 'TableType': 'table', 'CustomSQL': ''}]
            
            for tbl in rows_table:

                server_name = next(iter({item["ServerName"] for item in rows_conn if item["ConnectionID"] == tbl['ConnectionID'] and item["DataSourceID"] == tbl['DataSourceID']}))
                database_name = next(iter({item["DatabaseName"] for item in rows_conn if item["ConnectionID"] == tbl['ConnectionID'] and item["DataSourceID"] == tbl['DataSourceID']}))
                # print("server_name", server_name)
                # print("database_name", database_name)

                schema_name = tbl['SchemaName'].strip()
                table_id = tbl['TableID'].strip()
                table_name = tbl['PresentationTableName'].strip()
                custom_sql = tbl['CustomSQL'].strip()

                # print("tbl", custom_sql)

                for row in rows_columns:
                    if row['TableID'] == table_id:
                        table = table_name
                        column = row['ColumnName'].strip()
                        datatype = TYPE_MAPPING[row['DataType'].strip()] # Add DataType conversion code here, example: Integer -> int64, Text -> string, etc.. Madhu to look later
                        # print("DEBUG", schema, table, column, datatype)

                        if table not in tables:
                            tables[table] = []
                        
                        tables[table].append({'ColumnName': column, 'DataType': datatype})
                        # print('Schema', schema, 'ColumnName', column, 'DataType', datatype)

                tmdl_file_path = f'{report_directory}/TemplateReport.SemanticModel/definition/tables/{table_name}.tmdl'

                # Build TMDL text in memory
                lines = []

                for tbls, cols in tables.items():
                    if tbls == table:
                        lines.append(f"table  '{table}'\n")
                        for col in cols:
                            lines.append(f"\tcolumn '{col['ColumnName']}'\n")
                            lines.append(f"\t\tdataType: {col['DataType']}\n")
                            # lines.append(f"\tformatString: Long Date\n")
                            # lines.append(f"\tisHidden\n")
                            lines.append(f"\t\tdataCategory: {col['ColumnName']}\n")
                            lines.append(f"\t\tsummarizeBy: none\n")
                            lines.append(f"\t\tsourceColumn: {col['ColumnName']}\n")
                            lines.append("\n")
                            lines.append(f"\t\tannotation SummarizationSetBy = Automatic\n")
                            # lines.append(f"\tannotation PBI_ChangedProperties = [\"IsHidden\"]\n")
                            # lines.append(f"\tannotation UnderlyingDateTimeDataType = Date\n")
                            # lines.append(f"\tannotation PBI_FormatHint = {{\"currencyCulture\":\"en-GB\"}}\n")
                        lines.append("\n")

                        lines.append(f"\tpartition '{table}' = m\n")
                        lines.append("\t\tmode: import\n")
                        lines.append("\t\tsource =\n")
                        lines.append("\t\t\tlet\n")
                        lines.append(f'\t\t\t    CustomSQL = "{custom_sql}",\n')
                        if custom_sql == "":
                            lines.append(f'\t\t\t\t    Source = Sql.Database("{server_name}", "{database_name}"),\n')
                            lines.append(f'\t\t\t\t    Data = Source{{[Schema="{schema_name}",Item="{table}"]}}[Data]\n')
                        else:
                            lines.append(f'\t\t\t\t    Data = Sql.Database("{server_name}", "{database_name}", [Query=CustomSQL])\n')
                        lines.append("\t\t\tin\n")
                        lines.append("\t\t\t    Data\n")
                        lines.append("\n")

                        lines.append("\tannotation PBI_ResultType = Table\n")

                tmdl_text = "".join(lines)

                # Upload directly to Blob Storage
                blob_client = container_client.get_blob_client(tmdl_file_path)
                blob_client.upload_blob(tmdl_text, overwrite=True)            

            migration_logger.info(f"Created {len(tables)} table .tmdl files in: {report_directory}/TemplateReport.SemanticModel/tables/")
        except Exception as e:
            migration_logger.error(f"Error creating table .tmdl files: {e}")
            # print(f"---->Error creating table .tmdl files: {e}")

    def create_model_file(metadata_directory, report_directory):
        migration_logger.info(f"Creating model.tmdl in: {report_directory}")
        try:
            table_csv_file = metadata_directory + '/Tables.csv'

            # Get file client for the blob/file
            file_client = container_client.get_blob_client(table_csv_file)
            # Download the file content
            download = file_client.download_blob()
            csv_content = download.readall().decode('utf-8')
            # Parse CSV from string
            reader_conn = csv.DictReader(StringIO(csv_content))
            rows_table = list(reader_conn)

            # Extract unique table names
            tables = list({item["PresentationTableName"] for item in rows_table})

            # report_directory += '/' + report_name
            tmdl_file_path = f'{report_directory}/TemplateReport.SemanticModel/definition/model.tmdl'
            lines = []
            # Model metadata
            lines.append("model Model\n")
            lines.append("\tculture: en-US\n")
            lines.append("\tdefaultPowerBIDataSourceVersion: powerBI_V3\n")
            lines.append("\tsourceQueryCulture: en-US\n")
            lines.append("\tdataAccessOptions\n")
            lines.append("\t\tlegacyRedirects\n")
            lines.append("\t\treturnErrorValuesAsNull\n")
            lines.append("\n")

            # Query order annotation
            lines.append(f"annotation PBI_QueryOrder = {str(tables).replace("'", '\"')}\n")
            lines.append("\n")

            # Misc annotations
            lines.append("annotation __PBI_TimeIntelligenceEnabled = 1\n")
            lines.append("\n")

            lines.append("annotation PBIDesktopVersion = 2.146.705.0 (25.08)+b71502aff0a01340c88f384884ef42771068f115\n")
            lines.append("\n")

            lines.append("annotation PBI_ProTooling = [\"DevMode\"]\n")
            lines.append("\n")

            # References to tables
            for tbl in tables:
                lines.append(f"ref table '{tbl}'\n")
            lines.append("\n")

            # Culture info
            lines.append("ref cultureInfo en-US\n")
            lines.append("\n")

            # Final TMDL text
            tmdl_text = "".join(lines)

            # Upload to Blob
            blob_client = container_client.get_blob_client(tmdl_file_path)
            blob_client.upload_blob(tmdl_text, overwrite=True)

            migration_logger.info(f"Created model.tmdl file: {tmdl_file_path}")
        except Exception as e:
            migration_logger.error(f"Error creating model.tmdl: {e}")

    def write_relationship_tmdl(left_table, left_col, right_table, right_col, cardinality):
        rel_id = str(uuid.uuid4())
        
        tmdl = f"relationship {rel_id}\n"
        
        # Map cardinality to crossFilteringBehavior
        if cardinality in ["one-to-one", "many-to-many"]:
            tmdl += "    crossFilteringBehavior: bothDirections\n"
        # For one-to-many or many-to-one, TMDL default is single direction
        # You can adjust direction by swapping from/to columns
        if cardinality == "one-to-many":
            left_table, right_table = right_table, left_table
            left_col, right_col = right_col, left_col
        
        tmdl += f"    fromColumn: '{left_table}'.{left_col}\n"
        tmdl += f"    toColumn: '{right_table}'.{right_col}\n\n"
        
        return tmdl

    def create_relationships_file(metadata_directory, report_directory):
        migration_logger.info(f"Creating relationships.tmdl in: {report_directory}")
        try:
            rel_csv_file = metadata_directory + '/Relationships.csv'
            table_csv_file = metadata_directory + '/Tables.csv'

            rows = []
            relationships = []

            # Get file client for the blob/file
            file_client = container_client.get_blob_client(rel_csv_file)
            # Download the file content
            download = file_client.download_blob()
            csv_content = download.readall().decode('utf-8')
            # Parse CSV from string
            reader_conn = csv.DictReader(StringIO(csv_content))
            rows = list(reader_conn)

            file_client = container_client.get_blob_client(table_csv_file)
            download = file_client.download_blob()
            csv_content = download.readall().decode('utf-8')
            reader_conn = csv.DictReader(StringIO(csv_content))
            rows_table = list(reader_conn)


            for row in rows:
                from_table = next(iter({item["PresentationTableName"] for item in rows_table if item["TableID"] == row['LeftTableID']}))
                to_table = next(iter({item["PresentationTableName"] for item in rows_table if item["TableID"] == row['RightTableID']}))
                # print("server_name", server_name)
                # print("database_name", database_name)

                # from_table = row['LeftTable'].split(".")[-1].strip('[]')
                from_column = row['LeftColumn'].strip('[]')
                # to_table = row['RightTable'].split(".")[-1].strip('[]')
                to_column = row['RightColumn'].strip('[]')
                cardinality = row['Cardinality'].strip()
                relationships.append({'from_table': from_table, 'from_column': from_column, 'to_table': to_table, 'to_column': to_column, 'cardinality': cardinality})
            
            # print("relationships", relationships)

            tmdl_file_path = f'{report_directory}/TemplateReport.SemanticModel/definition/relationships.tmdl'

            lines = []

            for rel in relationships:
                tmdl_text = write_relationship_tmdl(
                    left_table=rel['from_table'],
                    left_col=rel['from_column'],
                    right_table=rel['to_table'],
                    right_col=rel['to_column'],
                    cardinality=rel['cardinality']
                )
                lines.append(tmdl_text)

            # Combine all relationships into one TMDL file
            tmdl_text = "".join(lines)

            # Upload to blob (overwrite if exists)
            blob_client = container_client.get_blob_client(tmdl_file_path)
            blob_client.upload_blob(tmdl_text, overwrite=True)

            migration_logger.info(f"Created relationships.tmdl file: {tmdl_file_path}")
        except Exception as e:
            migration_logger.error(f"Error creating relationships.tmdl: {e}")


    ##### Generate Big Bang String for Agentic AI's Calls #####
    def _read_csv_flex(path: Path) -> pd.DataFrame:
        # Otherwise, treat as blob path and use container_client
        # Expect path as string (not Path) for blob
        blob_path = str(path)
        try:
            blob_client = container_client.get_blob_client(blob_path)
            download = blob_client.download_blob()
            csv_content = download.readall().decode('utf-8')
            return pd.read_csv(StringIO(csv_content), dtype=str, keep_default_na=False, na_filter=False, low_memory=False)
        except Exception as e:
            raise FileNotFoundError(f"Could not read blob or local file: {path}. Error: {e}")

    def csvs_to_bigbang_string(tables_csv_path: str, calculations_csv_path: str) -> str:
        """
        Read the two CSVs and return one concatenated string for AI Agent prompt.
        Each dataset is tagged with a header for clarity.
        """
        migration_logger.info(f"Reading CSVs for Big Bang string:\n Tables: {tables_csv_path}\n Calculations: {calculations_csv_path}")
        try:
            tables_df = _read_csv_flex(tables_csv_path)
            calcs_df  = _read_csv_flex(calculations_csv_path)

            tables_df.columns = [c.strip() for c in tables_df.columns]
            calcs_df.columns  = [c.strip() for c in calcs_df.columns]

            # Convert to string (pipe-separated for readability)
            tables_str = tables_df.to_csv(index=False, sep="|")
            calcs_str  = calcs_df.to_csv(index=False, sep="|")

            # Big bang concatenated string
            bigbang_prompt = (
                "=== TABLES METADATA ===\n"
                f"{tables_str}\n\n"
                "=== CALCULATIONS METADATA ===\n"
                f"{calcs_str}"
            )
            migration_logger.info("Successfully created Big Bang string for AI Agent.")
            return bigbang_prompt
        except Exception as e:
            migration_logger.error(f"Error creating Big Bang string: {e}")
            print(f"Error creating Big Bang string: {e}")


    # --- Example usage ---
    # bigbang_string = csvs_to_bigbang_string(
    #     r"D:\Projects\...\Tables.csv",
    #     r"D:\Projects\...\Calculations.csv"
    # )
    # print(bigbang_string[:1000])   # Print first 1000 chars for preview


    def send_tables_calcs_to_agent_and_save(
        tables_csv_path: str,
        calculations_csv_path: str,
        output_csv_path: str,
        project_endpoint: str,
        output_dir : str,
        agent_id: str,
        max_tokens: int = 30000
    ):
        migration_logger.info("Sending tables and calculations metadata to AI Agent...")
        try:
            #account_url = f"https://{account_name}.blob.core.windows.net"
            credential = DefaultAzureCredential()
            #blob_service_client = BlobServiceClient(account_url=account_url, credential=account_key)
            #input_container = blob_service_client.get_container_client(container_name)

            project_client = AIProjectClient(credential=credential, endpoint=project_endpoint)
            agent = project_client.agents.get_agent(agent_id)
            thread = project_client.agents.threads.create()
            # print(f"🧵 Created thread: {thread.id}")
            migration_logger.info(f"🧵 Created Thread: {thread.id} Using Agent: {agent.name} (ID: {agent.id})")  

            user_prompt = csvs_to_bigbang_string(tables_csv_path, calculations_csv_path)

            message = project_client.agents.messages.create(
                            thread_id=thread.id,
                            role=MessageRole.USER,
                            content=user_prompt
                        )

                    #run = project_client.agents.runs.create(thread_id=thread.id, agent_id=agent.id)
                    #run = project_client.agents.runs.wait(thread_id=thread.id, run_id=run.id)
                
            run = project_client.agents.runs.create_and_process(
                            thread_id=thread.id,
                            agent_id=agent.id)
                
            if run.status == "failed":
                error_msg = run.last_error or {"message": "Unknown agent failure"}
                print(f"❌ Run failed: {error_msg}")
                migration_logger.info(f"❌ Run failed: {error_msg}")
                
                    
                if "rate_limit" in str(error_msg).lower():
                    print("🕒 Rate limit hit. Waiting 90 seconds before retrying...")
                    migration_logger.info("🕒 Rate limit hit. Waiting 90 seconds before retrying...")
                    time.sleep(90)  # Wait longer than normal
                raise RuntimeError(f"Agent run failed: {error_msg}")

                    # Get response and extract PowerBIVisualTemplateName
            first_response = project_client.agents.messages.get_last_message_text_by_role(thread_id=thread.id, role=MessageRole.AGENT)
            first_text = first_response.text.value if first_response else ""
            print("🔍 First Agent Response Received")
            migration_logger.info("🔍 First Agent Response Received")

            if not output_csv_path:
                # Construct blob path inside your container
                output_csv_path = f"{output_dir}/AgentResponseCalculations.csv"

            # Upload to blob (overwrite if exists)
            blob_client = container_client.get_blob_client(output_csv_path)
            blob_client.upload_blob(first_text, overwrite=True)

            # Delete the thread after CSV creation  
            project_client.agents.threads.delete(thread.id)  
            print(f"🧹 Deleted thread: {thread.id}") 
            migration_logger.info(f"🧹 Deleted Thread: {thread.id}")
            migration_logger.info(f"Agent response saved to: {output_csv_path}")
            return output_csv_path
        except Exception as e:
            migration_logger.error(f"Error sending metadata to AI Agent: {e}")
            print(f"Error sending metadata to AI Agent: {e}")

    def create_measure_file(metadata_directory, report_directory):
        migration_logger.info(f"Creating Metrics.tmdl in: {report_directory}/TemplateReport.SemanticModel/definition/tables/")

        try:
            csv_file = metadata_directory + '/AgentResponseCalculations.csv'

            filtered_rows = []
           
            # Get file client for the blob/file
            file_client = container_client.get_blob_client(csv_file)
            # Download the file content
            download = file_client.download_blob()
            csv_content = download.readall().decode('utf-8')
            # Parse CSV from string
            reader_conn = csv.DictReader(StringIO(csv_content))
            filtered_rows = list(reader_conn)

            tmdl_file_path = f'{report_directory}/TemplateReport.SemanticModel/definition/tables/Metrics.tmdl'

            # Write TMDL file
            lines = []

            # Table header
            lines.append("table Metrics\n")
            lines.append(f"\tlineageTag: {str(uuid.uuid4())}\n")
            lines.append("\n")

            # Measures
            for row in filtered_rows:
                title = row['CalculationName']
                DAX_expression = row['DAX_expression']
                guid = str(uuid.uuid4())

                # Clean up measure name
                measure_name = title.replace("'", "").replace("=", "")

                lines.append(f"\tmeasure '{measure_name}' = {DAX_expression}\n")
                # lines.append("\t\tformatString: $#,0.###############;($#,0.###############);$#,0.###############\n")
                lines.append(f"\t\tlineageTag: {guid}\n")
                lines.append("\n")

            # Column definition
            lines.append("\tcolumn Column\n")
            lines.append("\t\tisHidden\n")
            lines.append("\t\tformatString: 0\n")
            lines.append(f"\t\tlineageTag: {str(uuid.uuid4())}\n")
            lines.append("\t\tsummarizeBy: sum\n")
            lines.append("\t\tisNameInferred\n")
            lines.append("\t\tsourceColumn: [Column]\n")
            lines.append("\n")

            lines.append("\t\tannotation SummarizationSetBy = Automatic\n")
            lines.append("\n")

            # Partition
            lines.append("\tpartition Metrics = calculated\n")
            lines.append("\t\tmode: import\n")
            lines.append('\t\tsource = Row("Column", BLANK())\n')
            lines.append("\n")

            # Annotations
            lines.append("\tannotation PBI_Id = 776fbf18a13d472392796cf4c7b18af5\n")
            lines.append("\n")
            lines.append(f"\tannotation {str(uuid.uuid4())} = {{\"Expression\":\"\"}}\n")
            lines.append("\n")

            # Final TMDL string
            tmdl_text = "".join(lines)

            # Upload to blob (overwrite if exists)
            blob_client = container_client.get_blob_client(tmdl_file_path)
            blob_client.upload_blob(tmdl_text, overwrite=True)

            migration_logger.info(f"Created Metrics.tmdl file: {tmdl_file_path}")
        except Exception as e:
            migration_logger.error(f"Error creating Metrics.tmdl: {e}")

    ############### Main Power BI Report Generation Call #################
    def generate_report():
        create_powerbi_project(TEMPLATE_PATH, OUTPUT_PATH)
        create_database_file(OUTPUT_PATH, '1600')
        
        create_table_files(METADATA_PATH, OUTPUT_PATH)
        create_model_file(METADATA_PATH, OUTPUT_PATH)
        create_relationships_file(METADATA_PATH, OUTPUT_PATH)

        send_tables_calcs_to_agent_and_save(f"{METADATA_PATH}/TableColumns.csv",f"{METADATA_PATH}/CalculatedFields.csv",None,PROJECT_ENDPOINT,METADATA_PATH,AGENT_ID,)
        create_measure_file(METADATA_PATH, OUTPUT_PATH)


    # create_powerbi_project('D:\TMDL POC\Template File', 'D:\TMDL POC\Output', 'Harm Prevention Performance Metrics')
    summary_logger.info(f"  Semantic Model Migration process started.")
    row_count, col_count, cal_count, rel_count, worksheets_count = generate_metadata(REPORT_FILE_PATH, METADATA_PATH)
    generate_report()
    summary_logger.info(f"      Extracted {row_count} tables. ")
    summary_logger.info(f"      Extracted {col_count} table columns. ")
    summary_logger.info(f"      Extracted {cal_count} unique calculated fields. ")
    summary_logger.info(f"      Extracted {rel_count} unique relationships. ")
    summary_logger.info(f"      Extracted {worksheets_count} unique worksheets. ")
    summary_logger.info(f"  Semantic Model Migration process completed.")

    # Release the summary_logger file handle
    for handler in summary_logger.handlers:
        handler.close()
        summary_logger.removeHandler(handler)

    for handler in migration_logger.handlers:
        handler.close()
        migration_logger.removeHandler(handler)

if __name__ == "__main__":
    main()
