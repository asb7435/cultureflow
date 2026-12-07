# 아키텍처 결정 기록

| 결정 | 근거와 상태 |
| --- | --- |
| 배치 실행 순서와 재처리 | 적용. [배치 신뢰성 설계](../architecture/step3_batch_orchestration.md) |
| CDC 이력과 현재 상태 분리, 오프셋 검증 | 적용. [CDC 설계](../architecture/step4_cdc_pipeline.md) |
| 하이브리드 검색, 증분 인덱싱, 구조화 응답, Runner | 적용. [기존 ADR 001~007](../architecture/step5_rag_service.md#11-기술적-의사결정) |
| 원본 증적 로컬 보존과 공개용 요약 | 적용. [ADR](evidence-retention.md) |
| 메일 일회용 토큰 기반 비밀번호 재설정 | 구현. SMTP 운영 설정 대기. [ADR](password-reset-email.md) |
| 기존 컨테이너 복구와 공개 주소 수명 분리 | 재시작 정책 적용, 고정 터널 후속 검토. [ADR](restart-and-tunnel.md) |

새 결정은 일시, 상태, 배경, 고려한 선택지, 선택 이유, 결과와 검증 근거 순서로 추가한다.
