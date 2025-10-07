import argparse
import json
import logging
import os
import signal
import sys
import time
from typing import Optional, Tuple

# Third-party library provided by Global Data Feeds
import gfdlws as gw


STOP_REQUESTED = False
READ_SLEEP_SECONDS = 0.05


def _handle_signal(signum, frame):  # type: ignore[no-untyped-def]
    global STOP_REQUESTED
    STOP_REQUESTED = True


def setup_logging(log_file_path: Optional[str]) -> None:
    log_handlers = [logging.StreamHandler(sys.stdout)]
    if log_file_path:
        log_handlers.append(logging.FileHandler(log_file_path))

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s",
        handlers=log_handlers,
        force=True,
    )


def read_text_file_if_exists(path: str) -> Optional[str]:
    try:
        with open(path, "r", encoding="utf-8") as handle:
            return handle.read().strip()
    except FileNotFoundError:
        return None


def load_endpoint_and_api_key() -> Tuple[str, str]:
    endpoint = os.getenv("GFD_ENDPOINT") or read_text_file_if_exists("endpoint.txt")
    api_key = os.getenv("GFD_API_KEY") or read_text_file_if_exists("api_key.txt")

    if not endpoint:
        raise RuntimeError(
            "Missing endpoint. Set env var GFD_ENDPOINT or create endpoint.txt"
        )
    if not api_key:
        raise RuntimeError(
            "Missing API key. Set env var GFD_API_KEY or create api_key.txt"
        )

    return endpoint, api_key


def connect(endpoint: str, api_key: str):  # type: ignore[no-untyped-def]
    logging.info("Connecting to WebSocket endpoint...")
    connection = gw.ws.connect(endpoint, api_key)
    logging.info("Connected.")
    return connection


def subscribe_option_chain(
    connection,  # type: ignore[no-untyped-def]
    exchange: str,
    product: str,
    expiry: str,
    option_type_for_api: str,
    strike: int,
    depth: int,
    unsubscribe: bool,
) -> None:
    logging.info(
        "Subscribing OptionChain: exch=%s %s %s around %s depth=%s unsubscribe=%s",
        exchange,
        product,
        expiry,
        strike,
        depth,
        unsubscribe,
    )
    gw.subscribeoptionchain.mass_subscribe_n_stream(
        connection,
        exchange,
        product,
        expiry,
        option_type_for_api,
        strike,
        depth,
        unsubscribe,
    )


def stream_messages(
    connection,  # type: ignore[no-untyped-def]
    duration_seconds: Optional[int],
) -> None:
    start_time = time.time()
    while True:
        if STOP_REQUESTED:
            logging.info("Stop requested. Exiting stream loop.")
            break

        if duration_seconds is not None and (time.time() - start_time) >= duration_seconds:
            logging.info("Duration reached (%ss). Exiting stream loop.", duration_seconds)
            break

        try:
            message = gw.ws.read_message(connection)
        except Exception as read_error:  # noqa: BLE001 - external lib call
            logging.error("Error while reading message: %s", read_error)
            break

        if not message:
            time.sleep(READ_SLEEP_SECONDS)
            continue

        try:
            # gfdlws may return bytes or str
            if isinstance(message, (bytes, bytearray)):
                message = message.decode("utf-8", errors="replace")

            parsed = json.loads(message)
            print(json.dumps(parsed, indent=2))
        except Exception:
            # Not JSON; print raw
            print(str(message))

        time.sleep(READ_SLEEP_SECONDS)


def safe_disconnect(connection) -> None:  # type: ignore[no-untyped-def]
    try:
        if hasattr(gw.ws, "disconnect"):
            gw.ws.disconnect(connection)  # type: ignore[call-arg]
    except Exception:  # noqa: BLE001 - shield caller from disconnect issues
        pass


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Subscribe and stream Option Chain data using Global Data Feeds WebSocket API."
        )
    )
    parser.add_argument(
        "--exchange",
        default="NFO",
        help="Exchange/segment code as per API (e.g., NFO)",
    )
    parser.add_argument(
        "--product",
        default="NIFTY",
        help="Underlying product/symbol (e.g., NIFTY, BANKNIFTY)",
    )
    parser.add_argument(
        "--expiry",
        default="07OCT2025",
        help="Expiry in DDMonYYYY or similar format as per API.",
    )
    parser.add_argument(
        "--strike",
        type=int,
        default=25000,
        help="Strike price around which to subscribe",
    )
    parser.add_argument(
        "--option-type",
        choices=["BOTH", "CE", "PE"],
        default="BOTH",
        help=(
            "Option type to subscribe: BOTH (default), CE, or PE. BOTH maps to API's empty string."
        ),
    )
    parser.add_argument(
        "--depth",
        type=int,
        default=15,
        help="Depth for the option chain subscription",
    )
    parser.add_argument(
        "--unsubscribe",
        action="store_true",
        help="If set, sends unsubscribe (oa=True) instead of subscribe",
    )
    parser.add_argument(
        "--duration",
        type=int,
        default=None,
        help=(
            "Optional number of seconds to run before exiting. If omitted, runs until interrupted."
        ),
    )
    parser.add_argument(
        "--log-file",
        default="optionchain_only.log",
        help="Optional log file path. Logs always go to stdout as well.",
    )
    return parser.parse_args()


def main() -> int:
    # Signal handling for graceful shutdown
    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    args = parse_args()
    setup_logging(args.log_file)

    option_type_for_api = "" if args.option_type == "BOTH" else args.option_type

    while not STOP_REQUESTED:
        try:
            endpoint, api_key = load_endpoint_and_api_key()
            connection = connect(endpoint, api_key)

            subscribe_option_chain(
                connection,
                exchange=args.exchange,
                product=args.product,
                expiry=args.expiry,
                option_type_for_api=option_type_for_api,
                strike=args.strike,
                depth=args.depth,
                unsubscribe=args.unsubscribe,
            )

            logging.info("Subscription successful. Listening for data...")
            stream_messages(connection, duration_seconds=args.duration)

            # Exit cleanly if duration specified; otherwise reconnect loop continues
            if args.duration is not None:
                break
        except Exception as error:  # noqa: BLE001 - top-level protection over external lib
            logging.error("Connection or subscription error: %s. Reconnecting in 5s...", error)
            time.sleep(5)
        finally:
            try:
                safe_disconnect(connection)  # type: ignore[arg-type]
            except Exception:
                pass

    logging.info("Exiting.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
