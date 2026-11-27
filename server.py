"""Server entry alias for environments that expect ``server.py``."""

from service import create_server, create_service, main

__all__ = ["create_server", "create_service", "main"]


if __name__ == "__main__":
    main()
