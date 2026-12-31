"""A small client of Kyuubi over HTTP for the end-to-end test: one Session is one connection of one person. The usual drivers do not let a client send the
settings of a single statement, and the test needs that (a client may ask for Scala there)."""
from __future__ import annotations

import base64
import time

from TCLIService import TCLIService, ttypes
from thrift.protocol import TBinaryProtocol
from thrift.transport import THttpClient

DONE = {ttypes.TOperationState.FINISHED_STATE}
FAILED = {ttypes.TOperationState.ERROR_STATE, ttypes.TOperationState.CANCELED_STATE, ttypes.TOperationState.CLOSED_STATE}


class Refused(Exception):
    """The server answered with an error."""


class Session:
    def __init__(self, url: str, user: str, password: str, settings: dict[str, str] | None = None) -> None:
        self.user = user
        self.http = THttpClient.THttpClient(url)
        self.http.setTimeout(200_000)
        self.headers = {"Authorization": "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode()}
        self.http.setCustomHeaders(self.headers)
        self.client = TCLIService.Client(TBinaryProtocol.TBinaryProtocol(self.http))
        request = ttypes.TOpenSessionReq(client_protocol=ttypes.TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V6, configuration=settings or {}, username=user)
        self.handle = self._call("OpenSession", request).sessionHandle

    def _call(self, name: str, request):
        try:
            answer = getattr(self.client, name)(request)
        except Exception as error:  # an HTTP 401 and the like
            raise Refused(f"HTTP code {self.http.code}, {type(error).__name__}") from error
        cookie = self.http.headers.get("Set-Cookie") if self.http.headers else None
        if cookie:       # as the JDBC driver does, or every call would sign in again
            self.http.setCustomHeaders({**self.headers, "Cookie": cookie.split(";")[0]})
        status = answer.status
        if status.statusCode not in (ttypes.TStatusCode.SUCCESS_STATUS, ttypes.TStatusCode.SUCCESS_WITH_INFO_STATUS, ttypes.TStatusCode.STILL_EXECUTING_STATUS):
            raise Refused(status.errorMessage or "no message")
        return answer

    def sql(self, statement: str, settings: dict[str, str] | None = None, seconds: float = 240) -> list[tuple]:
        operation = self._call("ExecuteStatement", ttypes.TExecuteStatementReq(self.handle, statement, settings or {}, runAsync=True)).operationHandle
        return self._rows(operation, seconds)

    def tables(self, catalog: str, schema: str, seconds: float = 240) -> list[tuple]:
        """What a tool such as DBeaver asks to draw its tree."""
        return self._rows(self._call("GetTables", ttypes.TGetTablesReq(self.handle, catalog, schema, "%", [])).operationHandle, seconds)

    def _rows(self, operation, seconds: float) -> list[tuple]:
        deadline = time.time() + seconds
        while True:
            state = self._call("GetOperationStatus", ttypes.TGetOperationStatusReq(operation))
            if state.operationState in FAILED:
                raise Refused(state.errorMessage or "no message")
            if state.operationState in DONE:
                break
            if time.time() > deadline:
                raise TimeoutError("the statement did not finish")
            time.sleep(0.2)
        if not operation.hasResultSet:
            return []
        result = self._call("FetchResults", ttypes.TFetchResultsReq(operation, ttypes.TFetchOrientation.FETCH_NEXT, 1000)).results
        columns = [next(v for v in vars(c).values() if v is not None).values for c in result.columns or []]
        return list(zip(*columns))

    def close(self) -> None:
        try:
            self._call("CloseSession", ttypes.TCloseSessionReq(self.handle))
        except Refused:
            pass
