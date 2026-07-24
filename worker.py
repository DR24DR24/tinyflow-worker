import json
import os
import socket
import time
import psycopg2

import boto3

# ======================================================
# CONFIG
# ======================================================

REGION = os.getenv("AWS_REGION", "eu-central-1")
QUEUE_URL = os.environ["QUEUE_URL"]

WAIT_TIME = 20          # long polling
VISIBILITY = 120        # время обработки
SLEEP_TIME = 30         # заглушка оптимизации

# ======================================================
# AWS
# ======================================================

sqs = boto3.client(
    "sqs",
    region_name=REGION
)



# ======================================================
# DATABASE
# ======================================================

def get_connection():

    return psycopg2.connect(
        host=os.environ["DB_HOST"],
        port=os.environ["DB_PORT"],
        database=os.environ["DB_NAME"],
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"]
    )

def update_task_status(task_id, status):

    conn = None

    try:

        conn = get_connection()

        cursor = conn.cursor()

        if status == "processing":

            cursor.execute(
                """
                UPDATE tasks
                SET status = %s
                WHERE task_id = %s
                """,
                (
                    status,
                    task_id
                )
            )


        elif status == "completed":

            cursor.execute(
                """
                UPDATE tasks
                SET 
                    status = %s,
                    finished_at = NOW()
                WHERE task_id = %s
                """,
                (
                    status,
                    task_id
                )
            )


        conn.commit()

        cursor.close()


    except Exception as e:

        print(
            "DB ERROR:",
            str(e),
            flush=True
        )


    finally:

        if conn:
            conn.close()


# ======================================================
# START
# ======================================================

print("=" * 50, flush=True)
print("TinyFlow Worker started", flush=True)
print("Hostname:", socket.gethostname(), flush=True)
print("Queue:", QUEUE_URL, flush=True)
print("=" * 50, flush=True)

# ======================================================
# MAIN LOOP
# ======================================================

while True:

    try:

        response = sqs.receive_message(
            QueueUrl=QUEUE_URL,
            MaxNumberOfMessages=1,
            WaitTimeSeconds=WAIT_TIME,
            VisibilityTimeout=VISIBILITY
        )

        messages = response.get("Messages", [])

        if not messages:
            continue

        message = messages[0]

        receipt = message["ReceiptHandle"]

        body = json.loads(message["Body"])

        task_id = body["task_id"]

        print("\n================================", flush=True)
        print("Task received", flush=True)
        print(json.dumps(body, indent=2), flush=True)
        print("================================", flush=True)

        # ---------------------------------------------
        # TODO:
        # Здесь позже будет TinyML оптимизация
        # ---------------------------------------------

        print("Processing...", flush=True)

        update_task_status(
            task_id,
            "processing"
        )
        print("Finished", flush=True)
        print("update_task_status(task_id,'processing'", flush=True)

        time.sleep(SLEEP_TIME)

        

        update_task_status(
            task_id,
            "completed"
        )
        print("update_task_status(task_id,'completed'", flush=True)
        # ---------------------------------------------
        # Delete message
        # ---------------------------------------------

        sqs.delete_message(
            QueueUrl=QUEUE_URL,
            ReceiptHandle=receipt
        )

        print(
            f"Deleted message: {body['task_id']}",
            flush=True
        )

    except Exception as e:

        print(
            "ERROR:",
            str(e),
            flush=True
        )

        time.sleep(5)
        