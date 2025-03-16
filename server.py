import grpc
from concurrent import futures
from sqlalchemy import create_engine
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pyarrow.fs import HadoopFileSystem
import time
import json
import requests
import lender_pb2
import lender_pb2_grpc
import math

DB_URL = "mysql+pymysql://root:abc@p4-mysql-1/CS544"
HDFS_PATH = "/hdma-wi-2021.parquet"
HDFS_WEB_URL = "http://nn:9870/webhdfs/v1"
HDFS_NAMENODE_HOST = "nn"  
HDFS_NAMENODE_PORT = 9870  
PARTITIONS_DIR = "/partitions/"

class LenderService(lender_pb2_grpc.LenderServicer):
    def DbToHdfs(self, request, context):
        try:
            engine = None
            for _ in range(10):
                try:
                    engine = create_engine(DB_URL)
                    conn = engine.connect()
                    break
                except Exception:
                    time.sleep(5)
            else:
                return lender_pb2.StatusString(status="Failed to connect to database")

            query = """
            SELECT l.*, lt.loan_type_name
            FROM loans l
            INNER JOIN loan_types lt ON l.loan_type_id = lt.id
            WHERE l.loan_amount > 30000 AND l.loan_amount < 800000
            """
            df = pd.read_sql(query, conn)

            table = pa.Table.from_pandas(df)
            hdfs = HadoopFileSystem("nn", 9000, replication=2, default_block_size=1 * 1024 * 1024)
            with hdfs.open_output_stream(HDFS_PATH) as out:
                pq.write_table(table, out)
            return lender_pb2.StatusString(status="Success")

        except Exception as e:
            return lender_pb2.StatusString(status=f"Error: {str(e)}")

    def BlockLocations(self, request, context):
        file_path = request.path  

        hdfs_url = f"http://{HDFS_NAMENODE_HOST}:{HDFS_NAMENODE_PORT}/webhdfs/v1{file_path}?op=GETFILEBLOCKLOCATIONS"
        print(f"Fetching HDFS block locations from: {hdfs_url}")

        try:
            response = requests.get(hdfs_url)
            response.raise_for_status()  

            block_data = response.json() 
            print(f"Received Block Data: {json.dumps(block_data, indent=2)}") 

            locations = {}

            for block in block_data["BlockLocations"]["BlockLocation"]:
                for datanode_id in block["hosts"]:  
                    locations[datanode_id] = locations.get(datanode_id, 0) + 1

            return lender_pb2.BlockLocationsResp(block_entries=locations)

        except requests.exceptions.RequestException as e:
            context.set_code(grpc.StatusCode.INTERNAL)
            context.set_details(f"Error fetching block locations: {str(e)}")
            return lender_pb2.BlockLocationsResp(block_entries={})



    def CalcAvgLoan(self, request, context):
        county_code = request.county_code
        partition_path = f"{PARTITIONS_DIR}{county_code}.parquet"

        try:
            hdfs = HadoopFileSystem(HDFS_NAMENODE_HOST, 9000)

            try:
                with hdfs.open_input_file(partition_path) as f:
                    table = pq.read_table(f)
                source = "reuse"
            except FileNotFoundError:
                with hdfs.open_input_file(HDFS_PATH) as f:
                    table = pq.read_table(f, filters=[("county_code", "=", county_code)])

                with hdfs.open_output_stream(partition_path) as out:
                    pq.write_table(table, out)

                source = "create"

            df = table.to_pandas()
            if df.empty:
                avg_loan = 0
            else:
                avg_loan = math.floor(df["loan_amount"].mean())  

            return lender_pb2.CalcAvgLoanResp(avg_loan=avg_loan, source=source)

        except Exception as e:
            context.set_code(grpc.StatusCode.INTERNAL)
            context.set_details(f"Error calculating average loan: {str(e)}")
            return lender_pb2.CalcAvgLoanResp(avg_loan=0, source="error")

def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    lender_pb2_grpc.add_LenderServicer_to_server(LenderService(), server)
    server.add_insecure_port("[::]:5000")
    server.start()
    print("Server started on port 5000")
    server.wait_for_termination()

if __name__ == "__main__":
    serve()