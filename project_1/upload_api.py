
import os

from fastapi import FastAPI, UploadFile, File, HTTPException
from google.cloud import storage
from google.api_core.exceptions import GoogleAPICallError, PreconditionFailed
from config import PROJECT_ID, BUCKET_NAME, PREFIX

app = FastAPI()

client = storage.Client(project=PROJECT_ID)
bucket = client.bucket(BUCKET_NAME)


@app.post("/upload")
def upload_csv(file: UploadFile = File(...)):

    filename = file.filename

    if not filename or not filename.lower().endswith(".csv"):
        raise HTTPException(
            status_code=400,
            detail="Only CSV files are allowed"
        )

    if "/" in filename or "\\" in filename:
        raise HTTPException(
            status_code=400,
            detail="Invalid filename"
        )

    blob_name = PREFIX + filename
    blob = bucket.blob(blob_name)

    try:
        blob.upload_from_file(
            file.file,
            rewind=True,
            content_type="text/csv",
            if_generation_match=0
        )

    except PreconditionFailed:
        raise HTTPException(
            status_code=409,
            detail="File already exists; use a new filename"
        )

    except GoogleAPICallError as error:
        print("GCS upload failed:", error)
        raise HTTPException(
            status_code=502,
            detail="Failed to upload file to GCS"
        )

    return {
        "message": "File uploaded successfully",
        "filename": filename,
        "gcs_path": f"gs://{BUCKET_NAME}/{blob_name}"
    }
