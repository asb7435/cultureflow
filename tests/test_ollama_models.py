import math
import time
import requests

BASE_URL = "http://127.0.0.1:11435"

EMBEDDING_MODEL = "bge-m3:latest"

GENERATION_MODEL = "qwen2.5:1.5b"


def get(path):

    response = requests.get(
        BASE_URL + path,
        timeout=15
    )

    response.raise_for_status()

    return response.json()


def post(path, payload, timeout=300):

    response = requests.post(
        BASE_URL + path,
        json=payload,
        timeout=timeout
    )

    response.raise_for_status()

    return response.json()


def wait_for_server():

    deadline = time.monotonic() + 90

    while time.monotonic() < deadline:

        try:

            metadata = get("/api/version")

            print(
                "OLLAMA_VERSION:",
                metadata["version"]
            )

            print("[PASS] Ollama readiness")

            return

        except requests.RequestException:

            time.sleep(2)

    raise TimeoutError(
        "OLLAMA_READINESS_TIMEOUT"
    )


def pull_model(model):

    installed = {
        item["name"]
        for item in get("/api/tags")["models"]
    }

    if model in installed:

        print("MODEL_EXISTS:", model)

        return

    print("PULL_MODEL:", model, flush=True)

    result = post(
        "/api/pull",
        {
            "model": model,
            "stream": False
        },
        timeout=1800
    )

    assert result["status"] == "success"

    print("[PASS] Model download:", model)


def validate_gpu(model):

    loaded = get("/api/ps")["models"]

    matches = [
        item for item in loaded
        if item["name"] == model
    ]

    assert len(matches) == 1, loaded

    item = matches[0]

    size = item["size"]

    vram = item.get("size_vram", 0)

    print("LOADED_MODEL:", model)

    print(
        "MODEL_MEMORY_MIB:",
        round(size / 1024**2, 2)
    )

    print(
        "GPU_MEMORY_MIB:",
        round(vram / 1024**2, 2)
    )

    assert size > 0

    print(
        "GPU_MEMORY_RATIO:",
        round(vram / size * 100, 2)
    )

    assert vram > 0, "GPU_INFERENCE_NOT_DETECTED"

    assert len(loaded) == 1, (
        "MULTIPLE_MODELS_LOADED"
    )

    print("[PASS] GPU model allocation")


def unload_model(model, endpoint):

    post(
        endpoint,
        {
            "model": model,
            "keep_alive": 0,
            "stream": False
        }
    )

    deadline = time.monotonic() + 60

    while time.monotonic() < deadline:

        loaded = get("/api/ps")["models"]

        if not loaded:

            print("[PASS] Model unloaded:", model)

            return

        time.sleep(1)

    raise RuntimeError(
        "MODEL_UNLOAD_TIMEOUT"
    )


def cosine_similarity(a, b):

    dot = sum(
        x * y for x, y in zip(a, b)
    )

    norm_a = math.sqrt(
        sum(x * x for x in a)
    )

    norm_b = math.sqrt(
        sum(y * y for y in b)
    )

    return dot / (norm_a * norm_b)


def test_embedding():

    print("\n===== EMBEDDING TEST =====")

    texts = [
        "서울에서 무료 미술 전시를 보고 싶어요.",
        "서울시 무료 미술관 전시 행사 안내",
        "데이터베이스 인덱스와 SQL 실행계획"
    ]

    started = time.monotonic()

    try:

        response = post(
            "/api/embed",
            {
                "model": EMBEDDING_MODEL,
                "input": texts,
                "truncate": False,
                "keep_alive": "60s"
            }
        )

        vectors = response["embeddings"]

        assert len(vectors) == len(texts)

        assert all(
            len(vector) == 1024
            for vector in vectors
        )

        assert all(
            math.isfinite(value)
            for vector in vectors
            for value in vector
        )

        related = cosine_similarity(
            vectors[0],
            vectors[1]
        )

        unrelated = cosine_similarity(
            vectors[0],
            vectors[2]
        )

        print("EMBEDDING_COUNT:", len(vectors))

        print("EMBEDDING_DIMENSION:", 1024)

        print(
            "RELATED_SIMILARITY:",
            round(related, 6)
        )

        print(
            "UNRELATED_SIMILARITY:",
            round(unrelated, 6)
        )

        assert related > unrelated, (
            "SEMANTIC_SMOKE_TEST_FAILED"
        )

        print(
            "EMBEDDING_SECONDS:",
            round(
                time.monotonic() - started,
                3
            )
        )

        validate_gpu(EMBEDDING_MODEL)

        print("[PASS] Korean semantic smoke test")

    finally:

        unload_model(
            EMBEDDING_MODEL,
            "/api/embed"
        )


def test_generation():

    print("\n===== GENERATION TEST =====")

    prompt = """
아래 행사 정보만 참고해서 한국어로 답변하세요.

행사명: 테스트 미술 전시
지역: 영등포구
요금: 무료
장소: 테스트 문화센터

질문:
영등포구에서 무료로 관람할 수 있는 전시는 무엇인가요?

행사명과 관람료를 포함해
두 문장 이내로 답변하세요.
"""

    started = time.monotonic()

    try:

        response = post(
            "/api/generate",
            {
                "model": GENERATION_MODEL,
                "prompt": prompt,
                "stream": False,
                "keep_alive": "60s",
                "options": {
                    "temperature": 0,
                    "num_ctx": 2048,
                    "num_predict": 128,
                    "seed": 42
                }
            }
        )

        answer = response["response"].strip()

        print("GENERATED_ANSWER:", answer)

        assert response["done"] is True

        assert answer

        assert "테스트 미술 전시" in answer

        assert "무료" in answer

        duration = response.get(
            "eval_duration", 0
        )

        tokens = response.get(
            "eval_count", 0
        )

        print("GENERATED_TOKENS:", tokens)

        if duration > 0:

            print(
                "TOKENS_PER_SECOND:",
                round(
                    tokens / (duration / 1e9),
                    2
                )
            )

        print(
            "GENERATION_SECONDS:",
            round(
                time.monotonic() - started,
                3
            )
        )

        validate_gpu(GENERATION_MODEL)

        print("[PASS] Korean generation smoke test")

    finally:

        unload_model(
            GENERATION_MODEL,
            "/api/generate"
        )


def main():

    wait_for_server()

    print("\n===== MODEL INSTALLATION =====")

    pull_model(EMBEDDING_MODEL)

    pull_model(GENERATION_MODEL)

    test_embedding()

    test_generation()

    print("\n===== MODEL INVENTORY =====")

    for model in get("/api/tags")["models"]:

        print(
            "MODEL:", model["name"],
            "| SIZE_MIB:",
            round(model["size"] / 1024**2, 2),
            "| DIGEST:", model["digest"]
        )

    assert not get("/api/ps")["models"]

    print("\n===== OLLAMA MODEL SUMMARY =====")

    print("EMBEDDING_MODEL:", EMBEDDING_MODEL)

    print("EMBEDDING_DIMENSION: 1024")

    print("EMBEDDING_GPU: PASS")

    print("SEMANTIC_SMOKE_TEST: PASS")

    print("GENERATION_MODEL:", GENERATION_MODEL)

    print("GENERATION_GPU: PASS")

    print("KOREAN_GENERATION: PASS")

    print("LOADED_MODELS_AFTER_TEST: 0")

    print("[SUCCESS] Ollama model validation")


if __name__ == "__main__":

    main()
