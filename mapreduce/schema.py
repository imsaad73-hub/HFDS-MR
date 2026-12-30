"""Dataset schemas. A schema turns one raw CSV row (dict) into the canonical clean record:
   (txid, t_hours, label, entity1, entity2, [feature values]) and names the features."""
from common import crc

PAYSIM_COLS = ["step", "type", "amount", "nameOrig", "oldbalanceOrg", "newbalanceOrig",
               "nameDest", "oldbalanceDest", "newbalanceDest", "isFraud", "isFlaggedFraud"]
IEEE_DROP = {"TransactionID", "TransactionDT", "isFraud"}


def _f(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return 0.0


class PaySim:
    name = "paysim"
    key_is_content_hash = True       # PaySim has no transaction id -> hash of the full row
    feature_names = ["type", "amount", "oldbalanceOrg", "newbalanceOrig", "oldbalanceDest",
                     "newbalanceDest", "errBalOrig", "errBalDest"]

    def __init__(self, tx_header=None, id_header=None):
        self.header = tx_header or PAYSIM_COLS

    def txid(self, line, row):
        return "%08x%08x" % (crc(line), crc(line[::-1]))

    def build(self, r):
        amt = _f(r["amount"])
        eo = _f(r["newbalanceOrig"]) + amt - _f(r["oldbalanceOrg"])
        ed = _f(r["oldbalanceDest"]) + amt - _f(r["newbalanceDest"])
        feats = [r["type"], r["amount"], r["oldbalanceOrg"], r["newbalanceOrig"],
                 r["oldbalanceDest"], r["newbalanceDest"], "%.4f" % eo, "%.4f" % ed]
        return dict(t=_f(r["step"]), label=r["isFraud"], e1=r["nameOrig"], e2=r["nameDest"],
                    amount=r["amount"], feats=feats)


class IeeeCis:
    name = "ieee"
    key_is_content_hash = False      # TransactionID joins transaction and identity tables

    def __init__(self, tx_header, id_header):
        self.header = tx_header
        self.id_cols = [c for c in id_header if c != "TransactionID"]
        self.tx_cols = [c for c in tx_header if c not in IEEE_DROP]
        self.feature_names = self.tx_cols + self.id_cols

    def txid(self, line, row):
        return row[0]

    def build(self, r):
        feats = [r.get(c, "") for c in self.tx_cols] + [r.get(c, "") for c in self.id_cols]
        card = r.get("card1", "")
        addr = r.get("addr1", "")
        return dict(t=_f(r["TransactionDT"]) / 3600.0, label=r["isFraud"],
                    e1="c" + card if card else "", e2="a" + addr if addr else "",
                    amount=r.get("TransactionAmt", "0"), feats=feats)


def get_schema(name, tx_header=None, id_header=None):
    if name == "paysim":
        return PaySim(tx_header)
    if name == "ieee":
        return IeeeCis(tx_header, id_header)
    raise SystemExit("unknown dataset: " + name)
