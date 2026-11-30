# AUTH-005 회원가입 생년월일 달력

생년월일 문자 입력을 Streamlit 달력 입력으로 교체했다. 첫 표시에는 날짜를 채우지 않으며 가입 시 선택을 요구한다. 선택 가능한 범위는 서버의 기존 생년월일 검증과 공유한다. 서울 시간으로 오늘보다 늦은 날짜는 사용할 수 없다.

합성 계정 인증 UI 12개를 통과했다. 생년월일을 비워 둔 가입, 정상 윤년 날짜의 저장, 미래 날짜의 서버 검증을 확인했다. 공개 Chromium 데스크톱 1280px과 모바일 390px에서 달력을 열고 날짜를 클릭해 값에 반영되는 점을 검증했다.

로컬 원본은 `docs/profiling/development/AUTH-005-_w_k2a6j/`, `docs/profiling/development/AUTH-005-h9yn_7b_/`, `docs/profiling/development/AUTH-005-nlh3k3en/`에 있다.
