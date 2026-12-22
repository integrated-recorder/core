# v0.2 요구사항 종결 기준

[판정 대장](REQUIREMENTS.tsv)의 ID는 고정한다. [상세 구현 위치와 과거 실험](REQUIREMENT_EVIDENCE.ko.md)을 함께 읽는다. 저장소에 있는 명세와 제품 경로를 대조한 작업 목록이며 원본 명세 ZIP 전체와의 누락 대조는 아직 끝나지 않았다. 이 목록만으로 릴리스 적격성을 선언할 수 없다.

* product / integration은 해당 행의 기능 구현과 제품 호출 경로를 각각 YES, PARTIAL, UNKNOWN, NA로 구분한다. 테스트 전용 구현은 제품으로 인정하지 않는다.
* automation의 PASS는 기재한 시험 범위의 통과 이력이다. OPEN은 미확정, NA는 자동화로 판정하지 않는 항목이다. 다른 SHA에서 재사용하려면 아래와 같이 다시 실행한다.
* external의 코드는 각각 BLOCKED_EXTERNAL이며 - 는 이 행에 추가 외부 시험이 없다는 뜻이다. 외부 검증은 장비·빌드·실행 결과를 별도로 연결해야 해제한다.
* 개발 종결은 구현·통합 충족과 해당 커밋의 자동화 성공을 모두 요구한다. 전체 종결은 추가로 외부 조건을 충족해야 한다. 시험 하나가 여러 행을 입증할 때는 해당 행에 해당하는 assertion만 인정한다.

## 명세와 증거

| ID | 기준 문서 | 제품 경로 |
|---|---|---|
| M0 | MODULE_BOUNDARIES, THREAT_MODEL, ADR-0001, RC12_BASELINE | identityprotocol, acquire, storage, recordingowner |
| M1 | PROTOCOL_IDENTITY_V1 | globalidentity, server, web의 global-identity 설정 |
| M2 | NODE_ENROLLMENT_V1, PROTOCOL_WITNESS_V1, PROTOCOL_IDENTITY_V1 | nodeidentity, globalidentity, identitywitness, witnessservice |
| M3 | PROTOCOL_DISCOVERY_V1, PROTOCOL_PEER_API_V1 | discovery, signalingprotocol, peertransport, peerapi, peercoordinator, control-plane |
| M4 | PROTOCOL_ARCHIVE_SNAPSHOT_V1/V2 | archiveindex, archivesnapshot, archivecatalog, peerapi |
| M5 | ADR-0002, PROTOCOL_ARCHIVE_SNAPSHOT_V2 | cryptoarchive, replication, server, web의 remote-archive-browser |
| M6 | PROTOCOL_AUTHORITY_V1, PROTOCOL_PEER_COMMAND_V1 | authority, peerapi, server |
| M7 | PROTOCOL_REPLICA_LEASE_V1 | control-plane, lease, replicacoordinator, replication |
| M8 | PROTOCOL_PEER_API_V1, PROTOCOL_AUTHORITY_V1 | web/src/components, web/src/identity, server |
| M9 | RC12_BASELINE, ../DEPLOYMENT.ko.md | runtimehost, server, scripts/install.py |

인수 기준은 `6fd9030eebec9ec9165f022038444ffa025db516`의 [CI](https://github.com/integrated-recorder/core/actions/runs/50811803444) 및 [Docker](https://github.com/integrated-recorder/core/actions/runs/50811801127)이다. 당시 미포함된 신규 시험에는 이 결과를 적용하지 않는다.

Go 행의 evidence는 internal 패키지와 Test 접두사를 생략한 함수명이다. control-plane은 cmd 아래에 있다. CI Fast Go checks에서 아래 명령으로 같은 SHA의 **시험과 패키지 양쪽** 통과를 확인하고 해당 run summary에 ID를 남긴다. 테스트 미실행·skip·패키지 실패는 통과할 수 없다.

```bash
set -o pipefail
go test -short -count=1 -json -timeout=30m ./... | python3 scripts/check_v02_requirements.py
```

나머지 증거는 같은 push의 두 workflow에서 해당 job과 step을 개별 확인한다. `gh run list --commit "$(git rev-parse HEAD)"`로 후보를 찾고 `gh run view RUN_ID --json headSha,jobs,conclusion,url`로 확인한다.

| 표기 | 실행 증거와 한계 |
|---|---|
| @imports, @fuzz, @witness | Fast Go checks의 의존성 검사, 9개 대상별 3초 변이, DirectoryAndWitnessProcessRecovery. 유한 fuzz와 로컬 프로세스 시험 |
| @vectors, @qr, @browse | Frontend checks 벡터 및 Vitest node-enrollment-qr, remote-archive-browser. 트랙 선택과 재인가 위치는 모의 플레이어 시험 |
| @tracks | Chrome Passkey recovery and node revocation 및 Chrome cross-identity playback의 제품 UI에서 두 번째 트랙으로 전환하고 새 암호문 요청·복호화·탐색 위치·재생 진행을 확인한다. 같은 원본 fMP4를 다른 좌표로 암호화한다. 전자는 프로세스 내 피어, 후자는 같은 호스트의 별도 프로세스다. 실기기 시험은 별도다. |
| @identity, @reenroll | Same-host의 Chrome Passkey recovery and node revocation. 가상 인증기와 폐기 후 재등록 |
| @play, @resume, @cross, @transfer, @vertical | Same-host의 Chrome lifecycle, 세션 종료 후 새 연결과 재인가·seek, cross-identity, rekey transfer 실행을 구분 |
| @webkit | Mobile WebKit replica receiver. 데스크톱 에뮬레이션 |
| @direct, @relay | Linux Docker Direct and relayed peers. 격리 네트워크 |
| @transfer | M6.18은 소유권 이전 뒤 양쪽 권한 목록이 비었을 때 각 세션 조회가 HTTP 200을 반환하고 상대가 사라졌는지 확인한다. 새 위임 뒤 명시적 연결 응답 204와 양쪽의 새 연결을 확인한다. 이미 공개한 평문의 회수는 보장하지 않는다. |
| @redial | M3.15는 Chrome 소유권 이전 시험의 두 백엔드에서 제품 Reconciler와 영속 커서를 사용한다. 수동 연결 요청 없이 양쪽 ICE 연결을 확인하고 한쪽 세션을 DELETE한 다음 다시 양쪽 연결을 확인한 후 복제한다. 시험 주기는 3초이며 제품은 30초다. 실제 망 단절은 M3.14와 구분한다. |
| @partition | M3.14는 직접 연결된 두 컨테이너 중 하나의 브리지를 분리한다. 양측 MonitorConnection 종료·채널 폐기와 이전 채널 송신 거부 후 재연결한다. 같은 프로세스의 명시적 재발신으로 새 세션 ID와 양방향 전송을 확인한다. 자동 재발신, WAN 및 실제 TURN 단절은 별도 검증이다. |
| @nfs-restore | M5.24는 32 MiB 전용 ext4를 NFS로 노출한다. 정상 복원과 서버 ENOSPC 후 미완료 평문 정리·폐기된 권한의 재시도 거부·정상 재시도·바이트 대조를 요구한다. 암호문은 로컬 임시 저장소에 둔다. M5.25의 LINK 성공 응답 유실과 음성 조회는 같은 NFS에서 이름을 잠시 옮겨 모의한다. 실제 패킷 유실이나 서버 장애 시험은 아니다. |
| @nfs | M9.13은 해당 SHA의 별도 Linux 러너 작업이 성공할 때만 확정한다. 로컬 NFSv4.2 export와 실제 Linux 클라이언트에서 root 쓰기 거부, UID 10001의 EACCES 및 정상 쓰기, 공급자 재시작 후 합성 archive를 검증한다. 운영 NAS, 다중 클라이언트와 망 단절은 FS로 남는다. |
| @mount, @quota, @upgrade, @logout, @secrets | Linux Docker RC12 install and v0.2 candidate upgrade의 tmpfs, ENOSPC, 설치·재시도·재시작·복원. 외부 플러그인은 합성 설정 파일이며 실제 외부 서비스 인증은 미포함 |
| @threat, @review | 위협 모델 및 독립 검토 기록 필요 |
| @ci | 동일 SHA의 CI 6개 job과 개발 브랜치 대상 Docker 2개 job. 다른 브랜치 전용 skip 제외 |

## 후보마다 종결하는 순서

1. 원본 이행과 권한 경계를 우선 확인한다. M9.03/10은 [52f98ecb의 RC12 Docker 이행](https://github.com/integrated-recorder/core/actions/runs/50995318732/job/157435300893)에서 로그아웃 세션 거부와 비공개 플러그인 파일 보존을 통과했다. M9.09는 RC12 fixture에 서명으로 명시적 등록 후 재개방을 확인하며 기존 계정에 암묵적으로 권한을 주지 않는다.
2. M3.12와 M4.10은 한 시험에서 세션 슬롯을 중지하고 같은 두 노드의 새 Pion 인증 후 predecessor를 모두 읽는다. 신호 전달은 시험용이며 실제 Runtime Host 프로세스 교체나 미디어 전송을 입증하지 않는다. M5.15는 서명된 envelope와 수신자 키로 RC12 payload를 복원하는 격리 시험이다.
3. M7.16은 손상·유예 이후 다른 Provider의 독립 동의와 전송·readback을 검증한다. 동일 프로세스의 실제 Pion 연결과 시험용 권한 저장소를 사용한다. 별도의 자동 Coordinator 시험과 구별한다. M7.23은 2,001번째 녹화를 대상으로 제안 발행까지 검증한다. 관리 목록 및 계약 저장소는 시험 대역이다. 실제 acquire.Manager의 10,025건 페이지 순회와 봉인·Archive ID 보존은 TestListForManagementPageTraversesBeyondTenThousandSummaries에서, RC12 ID 변환은 TestReplicaOfferLegacyArchiveAcrossEmptyPage에서 확인한다.
4. M8.09는 같은 녹화의 복제·갱신·재생·복원·재키잉·이전·권한 폐기·새 소유자의 Tombstone 기록까지 연결한다. 새 소유자가 기존 제공 노드의 위임이나 전달 경로를 상속하지 않는다. 다른 신원의 제공 노드에 대한 삭제 확인은 이 경로에서 얻지 못한다. 기존 신원 내 전달·삭제는 별도의 Chrome lifecycle 시험이다.
5. M9.12는 Git 이력에 자체 SHA를 먼저 기록할 수 없으므로 대장에서는 OPEN으로 유지한다. 아래 명령은 현재 HEAD, push 이벤트, 저장소, 브랜치, workflow, attempt, 필수 job 및 step을 검사해 성공한 실행만 ID별 URL과 함께 TSV로 내보낸다. 수동 검토와 외부 검증은 자동 승격하지 않는다.

```sh
python3 -B scripts/report_v02_requirements.py CI_RUN_ID DOCKER_RUN_ID > /tmp/ir-v02-evidence.tsv
```

항목 추가와 실제 종결을 구별한다. 예를 들어 RC12 보호와 복원 중 권한 변경을 더 세분한 M0.16–20, M5.17–22, M6.16–17은 기존 시험을 추적하는 행이다. 새로운 개발 완료 실적으로 합산하지 않는다. 최종 판정 전 미확보 원본 명세 대조와 아래 외부 증거가 필요하다.

## BLOCKED_EXTERNAL 해제 절차

| 코드 | 필요한 환경·권한과 판정 방법 |
|---|---|
| KEY | 신뢰된 HTTPS RP와 물리 인증기 두 개. 등록·분실 복구·기존 세션 거부·새 키 로그인을 확인 |
| PHONE | 실제 iPhone Safari, 카메라와 신뢰된 HTTPS. QR 등록 후 암호화 VOD 트랙 전환·seek·단절 복구 확인 |
| NODES | 다른 네트워크의 독립 Recorder와 동의한 Provider. 동일 Archive ID·payload 해시, 권한·임대 변경과 재시작 수렴 비교 |
| NET | 독립 NAT와 Discovery 두 곳. 실제 직접 연결, 한 곳 중단, 양쪽 재시작 및 재인가를 확인 |
| TURN | 외부 TURN 운영 권한과 단기 자격 증명. 직접 경로 차단 후 양단 selected pair의 relay와 실제 바이트 이동 확인 |
| WIT | 독립 관리 Witness 세 곳. 정족수 상실·상충·오래된 백업 재기동 시 동결 및 명시적 복구 확인. 2/3은 전역 최신성 증명이 아니다 |
| FS | 외부 NFS 서버와 독립된 클라이언트, 제한된 디스크. UID 10001로 권한 거부·용량 고갈·서버 또는 망 단절·복구 후 해시와 checkpoint 비교 |
| MIG | 승인된 실제 RC12 설치의 격리 복제본과 복구 가능한 전체 백업. 이행 전후 사용자·세션·설정·pin·archive 및 오프라인 복구 비교 |
| SEC | 독립 검토자에게 정확한 SHA와 위협 모델, 키 경계, 실패 시험을 제공하고 지적 사항별 수정·재검증 기록 확보 |
