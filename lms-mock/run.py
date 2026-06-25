import uvicorn

if __name__ == "__main__":
    uvicorn.run("lms_mock.app:app", host="0.0.0.0", port=8002, reload=True)
