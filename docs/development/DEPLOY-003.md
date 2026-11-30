# DEPLOY-003 컬처링크 공유 배너

2026-11-30 KST에 기존 공개 URL에 링크 미리보기를 추가했다. 앱 렌더링 단계에 태그를 삽입하는 방식은 미리보기 수집기가 자바스크립트를 실행하지 않을 수 있어, 공개 시연 이미지 빌드에서 초기 HTML에 제목·설명·이미지를 넣는 방식을 선택했다. 같은 출처에서 1200×630 JPEG 배너를 제공한다. 시연 UI만 재빌드했다.

공개 HTTPS의 초기 HTML에서 제목, 이미지 URL, 카드 유형을 확인했다. 해당 URL에서 JPEG를 내려받아 형식과 해상도를 검증했다. 기존 UI와 공개 UI의 헬스체크도 통과했다. 메신저별 캐시와 렌더링 동작은 미검증이다.

로컬 검증 원본은 `docs/profiling/development/DEPLOY-003-icvf97la/`와 `docs/profiling/development/DEPLOY-003-vxvd69a0/`에 있다. [배포 문서](../operations/demo-deployment.md)
