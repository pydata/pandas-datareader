import csv
from io import StringIO

from pandas_datareader.base import _BaseReader


class BankOfCanadaReader(_BaseReader):
    """Get data for the given name from Bank of Canada.

    Notes
    -----
    See `Bank of Canada <https://www.bankofcanada.ca/rates/>`__"""

    _URL = "https://www.bankofcanada.ca/valet/observations"

    @property
    def url(self):
        """API URL"""
        if not isinstance(self.symbols, str):
            raise ValueError("data name must be string")

        return f"{self._URL}/{self.symbols}/csv"

    @property
    def params(self):
        """Parameters to use in API calls"""
        return {
            "start_date": self.start.strftime("%Y-%m-%d"),
            "end_date": self.end.strftime("%Y-%m-%d"),
        }

    @staticmethod
    def _sanitize_response(response):
        """
        Clean up the response string
        """
        records = csv.reader(StringIO(response.text.lstrip("\ufeff"), newline=""))
        for row in records:
            if row == ["OBSERVATIONS"]:
                break
        else:
            return ""

        output = StringIO(newline="")
        writer = csv.writer(output)
        for row in records:
            if row == ["ERRORS"]:
                break
            if row:
                writer.writerow(row)
        return output.getvalue()
