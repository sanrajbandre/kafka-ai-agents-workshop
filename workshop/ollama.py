"""Ask a local model to select a reviewed suggestion from the incident evidence."""

from http.client import HTTPConnection, HTTPException
import json

MODEL = "qwen2.5:1.5b"


def suggest(report: dict) -> dict:
    evidence = {key: report[key] for key in (
        "status", "brokers", "partition_health", "partition", "write_probe", "broker_log_patterns"
    ) if key in report}
    step = report["next_step"]
    options = {"inspect_logs": "Review the recent Kafka broker and producer logs.",
               step["action"]: step["advice"]}
    evidence["available_actions"] = options
    payload = {
        "model": MODEL,
        "stream": False,
        "format": {
            "type": "object",
            "properties": {"action": {"type": "string", "enum": list(options)}},
            "required": ["action"],
            "additionalProperties": False,
        },
        "options": {"temperature": 0, "num_predict": 60},
        "messages": [
            {"role": "system", "content": (
                "Choose one available action for a fictional Kafka incident. "
                "A broker with state exited is stopped. If a broker is stopped and "
                "start_stopped_brokers is available, pick start_stopped_brokers. "
                "Use current cluster state ahead of historical log counts. Return only an action ID in JSON."
            )},
            {"role": "user", "content": json.dumps(evidence)},
        ],
    }
    connection = HTTPConnection("127.0.0.1", 11434, timeout=45)
    try:
        connection.request("POST", "/api/chat", json.dumps(payload), {"Content-Type": "application/json"})
        with connection.getresponse() as response:
            if response.status != 200:
                return {"error": f"Ollama returned HTTP {response.status}. Check that {MODEL} is installed."}
            body = response.read(65_537)
        if len(body) > 65_536:
            return {"error": "Ollama returned an oversized response."}
        result = json.loads(json.loads(body)["message"]["content"])
        if not isinstance(result, dict) or result.keys() != {"action"}:
            return {"error": "Ollama returned an invalid action."}
        action = result["action"]
        if not isinstance(action, str) or action not in options:
            return {"error": "Ollama returned an action outside the reviewed options."}
        return {"action": action, "suggestion": options[action]}
    except (OSError, HTTPException):
        return {"error": "Could not reach local Ollama. The diagnostic report is available above."}
    except (ValueError, KeyError, TypeError):
        return {"error": "Ollama did not return a readable action."}
    finally:
        connection.close()
