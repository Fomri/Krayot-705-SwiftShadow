# Running the SwiftShadow File Sharing Demo

## Requirements

Python 3 and the dependencies listed in `Messanger/requirements.txt` are required.

## Windows (CMD)

From the project root:

```powershell
py -m pip install -r Messanger\requirements.txt
py file_sharing_demo.py
```

## macOS

From the project root:

```bash
python3 -m pip install -r Messanger/requirements.txt
python3 file_sharing_demo.py
```

## Linux

From the project root:

```bash
python3 -m pip install -r Messanger/requirements.txt
python3 file_sharing_demo.py
```

## Using the demo

1. Choose **Log in** and enter an existing Peer ID, or choose **Register as a new peer**.
2. Keep the app open while connected to the DA.
3. Put files you want to share in the `files` folder beside `file_sharing_demo.py`. The folder is created automatically if it does not exist.
4. Choose **Open file list** to browse the files registered with the DA and start a download.
5. Downloaded files are saved in the same `files` folder. Peer activity is logged under `logs`.

Each peer that shares a file must stay online and keep the app running during the transfer.