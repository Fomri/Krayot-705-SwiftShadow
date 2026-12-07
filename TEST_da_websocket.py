import json
from websocket import create_connection

DA_URL = "wss://swiftshadow-da.fomri2009.workers.dev/ws"


def main():
    ws = create_connection(DA_URL, timeout=5)
    try:
        ws.send(json.dumps({"action": "PING"}))
        response = json.loads(ws.recv())

        if response.get("action") != "PONG":
            raise RuntimeError(f"Unexpected DA response: {response!r}")

        print("WebSocket PING/PONG passed:", response)
    finally:
        ws.close()


if __name__ == "__main__":
    main()