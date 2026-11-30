# CultureFlow 프로젝트 개요

CultureFlow는 서울 문화행사 데이터와 합성 사용자 행동을 수집해 분석용 레이크하우스와 추천 서비스로 연결한다. Spark·Iceberg가 데이터 계층을 구성하고, Airflow가 배치와 CDC 후속 처리 및 벡터 동기화를 조율한다. Streamlit 기반 CultureLink는 Trino와 Qdrant를 검색에 사용하고 Ollama의 응답에서 구조와 인용을 검사한다.

데이터 엔지니어링 포트폴리오에서는 배치 재처리, CDC 부분 실패 복구, 저장소 영속성, 데이터 계층 간 대조를 중심으로 설명한다. 로컬 컨테이너 검증과 외부 HTTPS의 비인증 차단을 확인했다. PIN 인증 후 브라우저 시연은 미확인이다.

[개발 이력](development_timeline.md) · [기술 성과](technical_highlights.md) · [실측 지표](achievement_metrics.md) · [증적 인덱스](evidence_index.md) · [문제 해결](troubleshooting_cases.md) · [경력기술서 문구](resume_bullets.md) · [면접 질문](interview_questions.md) · [제한 사항](limitations.md)
