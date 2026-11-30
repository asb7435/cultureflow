# DEPLOY-006 공개 공유 도메인 연결

사용자가 설정한 CNAME을 확인하고 GitHub Pages에 `culturelink.kro.kr`을 연결했다. 기존 앱 주소는 공유 페이지가 자동으로 여는 대상으로 유지했다. DNS가 가리키는 GitHub Pages를 사용해 새 호스팅 서비스를 추가하지 않았다. 제목과 배너 메타데이터의 기준 URL을 새 도메인으로 갱신했다.

게시 브랜치 커밋은 `da7e7f1`이다. 새 주소의 HTTP 페이지와 JPEG를 확인했고 Chromium에서 앱으로 자동 이동함을 검증했다. 앱의 기존 HTTPS 헬스도 정상이다. 확인 시점에는 새 도메인 자체의 인증서가 준비되지 않아 신뢰된 HTTPS와 HTTPS 강제를 확인하지 못했다. 인증서가 발급되면 새 주소의 페이지, 배너, 자동 이동을 HTTPS에서 확인하고 GitHub Pages의 HTTPS 강제를 활성화한다.

로컬 원본은 `docs/profiling/development/DEPLOY-006-p5l46d4z/`, `docs/profiling/development/DEPLOY-006-_pske1go/`, `docs/profiling/development/DEPLOY-006-4tgf11qy/`, `docs/profiling/development/DEPLOY-006-i5ib0yuo/`에 있다.
