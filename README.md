# Seoul CMIP6 B-0 자동 수집

서울 인접 격자 37.625N, 126.875E. NASA NEX-GDDP-CMIP6 v2.0만 사용. 기존 296개 CSV는 seed_data.zip으로 재사용. SSP585는 제외. 원본 달력 유지. 전체 지구 파일 다운로드 비활성화.

## GitHub 실행
1. GitHub에서 새 저장소를 생성한다. 공개 여부는 직접 결정한다. 공개 저장소의 표준 실행기는 무료이나 자료와 코드가 공개된다. 비공개 저장소는 사용량 한도가 있으므로 초과 결제 예산을 확인한다.
2. 압축을 풀고 auto_collect.py, nex_seoul_collector.py, requirements.txt, seed_data.zip, README.md를 저장소 최상위에 업로드한다.
3. Add file → Create new file에서 `.github/workflows/collect.yml`을 입력하고 압축 속 같은 이름의 파일 내용을 붙여넣어 기본 브랜치에 커밋한다. (숨김 폴더가 보이지 않으면 workflow_collect.txt를 복사한다.)
4. Actions → Seoul CMIP6 collector → Run workflow. 첫 단계는 historical_max, minutes는 90. 완료 전에 컴퓨터를 꺼도 된다. 작업이 종료되면 Actions에서 다시 실행할 수 있다. 실패·누락은 자동 재시도하며 저장된 데이터는 생략된다.
5. data/progress.json, data/inventory_status.json, data/collector_log.jsonl 확인. 워크플로가 git push 권한 오류를 내면 저장소 Settings → Actions → General의 정책을 확인한다. 조직 정책이 우선할 수 있다.
6. historical_max 완료 후 core, 이후 all 순서. 파일이 실제 배포되지 않은 경우 unavailable로 기록하며, 성공으로 간주하지 않는다. 여러 앙상블 멤버가 제공되면 모두 별도 저장한다.
7. 결과 다운로드는 저장소 Code → Download ZIP. data/ 폴더가 결과이다.

## 단계
- historical_max: 4개 모형 1950–2014 일최고 (1981–2014 우선).
- core: historical 세 변수 + SSP245 2015–2100 세 변수.
- all: core + SSP126/370 2015–2100 세 변수.

2개 요청만 병렬 실행. 실패시 1회 재시도, 연속 오류 8건이면 중단. 각 10개 처리 후 커밋. 실행 시간 제한은 새 요청 시작을 중단하는 기준이며 진행중 요청/재시도 때문에 실제 시간이 조금 더 걸릴 수 있다. 자동 예약 실행은 비용/서비스 정책 확인 전 비활성화. NASA NCSS와 GitHub Actions 통합 실행은 아직 실증되지 않음. v6.2 모델은 변경하지 않음.
