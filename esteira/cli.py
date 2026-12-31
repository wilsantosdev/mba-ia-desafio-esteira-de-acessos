"""Entrypoint CLI `esteira-api` para subir a API em http://localhost:8000."""

from __future__ import annotations

import uvicorn

HOST = "127.0.0.1"
PORTA = 8000


def main() -> None:
    print(f"Esteira de Acessos da Nimbus em http://localhost:{PORTA}")
    uvicorn.run("esteira.api:app", host=HOST, port=PORTA)


if __name__ == "__main__":
    main()
