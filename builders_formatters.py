"""Message Builders and Message Formatters (POX, SOAP, Text, Binary, Hessian, JSON)."""

from __future__ import annotations

import base64
import json
import xml.etree.ElementTree as ET
from typing import Any


SUPPORTED_TYPES = {
    "application/xml": "POX",
    "application/soap+xml": "SOAP",
    "text/plain": "Text",
    "application/octet-stream": "Binary",
    "application/hessian": "Hessian",
    "application/json": "JSON",
}


def _xml_to_dict(element: ET.Element) -> dict[str, Any]:
    children = list(element)
    if not children:
        return {element.tag.split("}")[-1]: (element.text or "").strip()}
    result: dict[str, Any] = {}
    for child in children:
        tag = child.tag.split("}")[-1]
        if list(child):
            val = _xml_to_dict(child)[tag]
        else:
            val = (child.text or "").strip()
        result[tag] = val
    return {element.tag.split("}")[-1]: result}


def _dict_to_xml(tag: str, data: Any) -> ET.Element:
    elem = ET.Element(tag)
    if isinstance(data, dict):
        for k, v in data.items():
            elem.append(_dict_to_xml(str(k), v))
    elif isinstance(data, list):
        for item in data:
            elem.append(_dict_to_xml("item", item))
    else:
        elem.text = str(data)
    return elem


class MessageBuilder:
    """Converts raw wire payloads into internal Python dict/normalized format."""

    @staticmethod
    def build(raw_body: bytes | str, content_type: str) -> Any:
        ctype = content_type.split(";")[0].strip().lower()
        raw_bytes = raw_body.encode("utf-8") if isinstance(raw_body, str) else raw_body

        if ctype == "application/json":
            return json.loads(raw_bytes.decode("utf-8")) if raw_bytes else {}

        if ctype == "application/xml":  # POX (Plain Old XML)
            root = ET.fromstring(raw_bytes.decode("utf-8"))
            return _xml_to_dict(root)

        if ctype == "application/soap+xml":  # SOAP Envelope
            root = ET.fromstring(raw_bytes.decode("utf-8"))
            for elem in root.iter():
                if elem.tag.split("}")[-1] == "Body":
                    children = list(elem)
                    if children:
                        return _xml_to_dict(children[0])
            return _xml_to_dict(root)

        if ctype == "text/plain":
            return {"text": raw_bytes.decode("utf-8")}

        if ctype == "application/octet-stream":  # Binary (base64 envelope)
            return {
                "binary_b64": base64.b64encode(raw_bytes).decode("ascii"),
                "size": len(raw_bytes),
            }

        if ctype == "application/hessian":
            # Simplified Hessian-like binary framing for demonstration
            # (uses a safe JSON-in-length-prefixed binary frame instead of raw pickle).
            if raw_bytes.startswith(b"HSN1"):
                length = int.from_bytes(raw_bytes[4:8], "big")
                return json.loads(raw_bytes[8 : 8 + length].decode("utf-8"))
            # Fallback if raw JSON bytes passed under hessian content type
            return json.loads(raw_bytes.decode("utf-8"))

        # Default fallback
        return {"raw": raw_bytes.decode("utf-8", errors="replace")}


class MessageFormatter:
    """Converts internal normalized payloads back into wire format."""

    @staticmethod
    def format(payload: Any, content_type: str) -> bytes:
        ctype = content_type.split(";")[0].strip().lower()

        if ctype == "application/json":
            return json.dumps(payload, ensure_ascii=False).encode("utf-8")

        if ctype == "application/xml":  # POX
            root = _dict_to_xml("Response", payload if isinstance(payload, dict) else {"value": payload})
            return ET.tostring(root, encoding="utf-8", xml_declaration=True)

        if ctype == "application/soap+xml":  # SOAP
            env = ET.Element(
                "soap:Envelope",
                {"xmlns:soap": "http://www.w3.org/2003/05/soap-envelope"},
            )
            body = ET.SubElement(env, "soap:Body")
            body.append(_dict_to_xml("Response", payload if isinstance(payload, dict) else {"value": payload}))
            return ET.tostring(env, encoding="utf-8", xml_declaration=True)

        if ctype == "text/plain":
            if isinstance(payload, dict) and "text" in payload:
                return str(payload["text"]).encode("utf-8")
            return str(payload).encode("utf-8")

        if ctype == "application/octet-stream":
            if isinstance(payload, dict) and "binary_b64" in payload:
                return base64.b64decode(payload["binary_b64"])
            return str(payload).encode("utf-8")

        if ctype == "application/hessian":
            encoded = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            return b"HSN1" + len(encoded).to_bytes(4, "big") + encoded

        return json.dumps(payload, ensure_ascii=False).encode("utf-8")
