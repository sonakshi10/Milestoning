import pandas as pd
from snowflake.connector import connect

class SnapshotMilestone:
    LIVE_BATCH = 9999
    
    def __init__(self, conn, stage_table: str, target_table: str, key_cols: list):
        self.conn = conn
        self.stage_table = stage_table
        self.target_table = target_table
        self.key_cols = key_cols
    
    def load_to_stage(self, df: pd.DataFrame):
        """Load raw data to stage table."""
        cursor = self.conn.cursor()
        cursor.execute(f"TRUNCATE TABLE {self.stage_table}")
        
        from snowflake.connector.pandas_tools import write_pandas
        write_pandas(self.conn, df, self.stage_table.split('.')[-1])
        cursor.close()
        print(f"✓ Loaded {len(df)} rows to stage")
    
    def get_next_batch_id(self) -> int:
        cursor = self.conn.cursor()
        cursor.execute(f"SELECT COALESCE(MAX(batch_id_in), 0) + 1 FROM {self.target_table} WHERE batch_id_in < {self.LIVE_BATCH}")
        batch_id = cursor.fetchone()[0]
        cursor.close()
        return batch_id
    
    def process_snapshot(self):
        """Compare MD5 hashes and apply snapshot milestoning."""
        batch_id = self.get_next_batch_id()
        cursor = self.conn.cursor()
        key_join = " AND ".join([f"tgt.{k} = stg.{k}" for k in self.key_cols])
        
        try:
            # Close deleted records
            cursor.execute(f"""
                UPDATE {self.target_table} tgt
                SET batch_id_out = {batch_id}
                WHERE batch_id_out = {self.LIVE_BATCH}
                AND NOT EXISTS (
                    SELECT 1 FROM {self.stage_table} stg WHERE {key_join}
                )
            """)
            deleted = cursor.rowcount
            
            # Close changed records (MD5 hash mismatch)
            cursor.execute(f"""
                UPDATE {self.target_table} tgt
                SET batch_id_out = {batch_id}
                WHERE batch_id_out = {self.LIVE_BATCH}
                AND EXISTS (
                    SELECT 1 FROM {self.stage_table} stg 
                    WHERE {key_join}
                    AND tgt.row_hash != stg.row_hash
                )
            """)
            changed = cursor.rowcount
            
            # Insert new and changed records
            cursor.execute(f"""
                INSERT INTO {self.target_table}
                SELECT stg.*, {batch_id}, {self.LIVE_BATCH}
                FROM {self.stage_table} stg
                WHERE NOT EXISTS (
                    SELECT 1 FROM {self.target_table} tgt
                    WHERE {key_join}
                    AND tgt.batch_id_out = {self.LIVE_BATCH}
                )
                OR EXISTS (
                    SELECT 1 FROM {self.target_table} tgt
                    WHERE {key_join}
                    AND tgt.batch_id_out = {batch_id}
                    AND tgt.row_hash != stg.row_hash
                )
            """)
            inserted = cursor.rowcount
            
            self.conn.commit()
            print(f"✓ Batch {batch_id}: Deleted={deleted}, Changed={changed}, Inserted={inserted}")
            
        except Exception as e:
            self.conn.rollback()
            raise e
        finally:
            cursor.close()


# Usage
if __name__ == "__main__":
    conn = connect(
        account='account', user='user', password='pwd',
        warehouse='wh', database='db', schema='schema'
    )
    
    # Prepare data with MD5 hash
    df = pd.DataFrame({
        'customer_id': [1, 2, 3],
        'name': ['Alice', 'Bob Updated', 'Charlie'],
        'email': ['a@x.com', 'b@x.com', 'c@x.com']
    })
    
    # Calculate MD5 hash before loading
    df['row_hash'] = df.apply(
        lambda row: pd.util.hash_pandas_object(row[['name', 'email']], index=False).iloc[0], 
        axis=1
    )
    
    # Initialize and process
    scd = SnapshotMilestone(
        conn=conn,
        stage_table="STG.CUSTOMER_STAGE",
        target_table="DIM.CUSTOMER",
        key_cols=['customer_id']
    )
    
    scd.load_to_stage(df)
    scd.process_snapshot()
    
    conn.close()
