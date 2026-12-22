# v0.2.0 Requirement-to-Evidence Matrix

[요구사항별 판정 기준과 외부 시험 절차](CLOSURE.ko.md) · [제품·통합·자동화·외부 검증 대장](REQUIREMENTS.tsv)

이 표는 개발 브랜치 `feat/v0.2-m0-foundation`의 구현과 제품 경로를 요구사항별 검증 체크포인트에 연결한다. 각 검증의 정확한 코드 SHA는 실행 증거에 별도로 적으며, 다른 SHA의 결과를 자동으로 승계하지 않는다. `LOCALLY VERIFIED`는 해당 행에 명시한 시험 범위만 뜻하며 마일스톤 전체 완료를 뜻하지 않는다. `.research/`는 추적되지 않는 연구 파일로 코드 증거에 포함하지 않는다.

## 요구사항과 증거

| M | 요구사항 | 제품 경로 / 명세 | 검증 증거 | 상태 및 남은 조건 |
|---|---|---|---|---|
| M0 | Wire 계약, 암호 프로파일, 위협 모델, 엄격한 파서, fork 동결 | `protocol/identity-v1`, `protocol/authority-v1`, `protocol/archive-snapshot-v1`, `protocol/cryptoarchive-v1`; `internal/authority/parse_fuzz_test.go`; `ADR-0001-cryptographic-profile.ko.md`, `THREAT_MODEL.ko.md`, `MODULE_BOUNDARIES.ko.md` | 기존 후보 CI `45670731303`; SHA `a876bc46`에서 Authority grant/event fuzz normal/race 및 두 parser 각각 2초 smoke 통과, malformed/duplicate/unknown/trailing/size-boundary seeds | **LOCALLY VERIFIED (프로토콜·파서 범위)**. 독립 보안 검토, 악의적 독립 저장소의 fork 수렴 및 v0.2 전체 릴리스 acceptance는 미완료. |
| M1 | Global Identity, Passkey, recovery-key 복구와 credential 교체 | `internal/globalidentity`, `internal/server/routes_global_identity.go`, `web/src/identity`, `web/src/components/settings/global-identity.tsx` | `0f298b33`에서 `npm run test:e2e:identity` — Go backend Chromium virtual authenticator 1/1; 복구 가능한 신원, Node enrollment/revocation, credential recovery | **LOCALLY VERIFIED (virtual authenticator)**. 실제 보안키/기기 Passkey, 장기 오프라인 복구, 독립 보안 검토는 미검증. |
| M2 | Node key·위임·폐기, 등록 증명, 공개 서명 이력, anti-rollback/fork-freeze | `internal/nodeidentity`, `internal/globalidentity`, `internal/discovery`, `internal/identitywitness`, `internal/witnessservice`, `internal/server/routes_node_identity.go`; `NODE_ENROLLMENT_V1.ko.md`, `PROTOCOL_IDENTITY_V1.ko.md`, `PROTOCOL_WITNESS_V1.ko.md` | `0f298b33`에서 `go test -count=1` 및 `go test -race -count=1` `./internal/globalidentity ./internal/discovery ./internal/authority`; node key 재시작/손상, enrollment proof, identity history/fork/freeze/resolution 테스트; `2fe8e161`에서 원격 Node key 제거 후 권한 거부, fake session disconnect 및 후속 reconcile no-redial normal + race x10; Chromium UI E2E는 별도 native 프로세스의 durable store 사이에 위임·폐기 이력을 파일로 전달; dirty tree에서 실제 HTTPS witness 서비스 3개와 운영 HTTP client를 결합한 2/3 freshness, stale-head 거부 및 quorum 미달 fail-closed 통합 시험 통과 | **PARTIAL**. 실제 별도 장비/네트워크에서 위임·폐기/fork 해결 수렴, 운영 Control 재시작 후 자동 재연결 차단은 미검증. 동일 호스트 Pion 연결 종료와 수신 프로세스 재시작 후 수동 재접속 거부는 아래 참조. 통합 witness는 한 호스트에서 실행한 서로 다른 key/state/HTTPS endpoint이며 독립 운영자나 외부 quorum을 증명하지 않는다. |
| M3 | Signed advertisement, Discovery federation, 인증된 signaling, WebRTC/TURN | `internal/discovery`, `internal/signalingprotocol`, `internal/peertransport`, `internal/peerapi`, `cmd/control-plane/peer_connection_reconciler.go`; `PROTOCOL_DISCOVERY_V1.ko.md` | 두 별도 TLS Discovery fixture의 advertise/lookup/signaling과 loopback Pion relay-only 통합시험; durable peer cursor scope/malformed-state 테스트; 재시작 5회 `1–4 → 5–8 → 9 → 1–4 → 5–8` 공정성 회귀. `00adc9ce`에서 직접 UDP 선택 경로(Host 또는 peer-reflexive)와 authenticated DataChannel을 normal/race 각각 20회 검사. 이번 dirty tree의 실제 3-process signaling E2E에서 long-lived accept loop가 보유한 stale local identity head를 재현하고, current head 갱신 후 handshake/import 성공; cross-identity browser playback/revoke E2E도 1/1 통과 | **PARTIAL**. 브라우저 시험은 제품의 연결 인가 함수와 로컬 Discovery fixture를 사용한다. 운영 Control Plane 전체와 독립 운영자, 서로 다른 네트워크/NAT, 외부 TURN 계정·경로, 실제 장시간 단절·재연결 acceptance는 미검증. |
| M4 | Archive ID, immutable snapshot/history, RC12 archive 호환 | `internal/archivesnapshot`, `internal/archivecatalog`, `internal/recorderengine`, `internal/acquire`; `PROTOCOL_ARCHIVE_SNAPSHOT_V1.ko.md`, `PROTOCOL_ARCHIVE_SNAPSHOT_V2.ko.md` | snapshot hash·init-map 공유 벡터; Engine `SealArchive`와 sharded RC12 fixture 테스트; duplicate canonical coordinate 회귀 SHA `9cd303a8`: package normal/race 통과 | **LOCALLY VERIFIED (snapshot/fixture)**. 전체 snapshot history의 독립 노드 복제와 원격 권한·재생 acceptance는 미완료. |
| M5 | DEK envelope, 객체 암호화, 재개 가능한 ciphertext 복제, byte-exact restore/playback | `internal/cryptoarchive`, `internal/replication`, `internal/peerapi`, `internal/server/routes_restore_copy.go`, `web/src/components/remote-archive-browser.tsx`, `web/src/identity/peer-playback.ts`; `ADR-0002-archive-encryption.ko.md` | Go/browser crypto vectors; lease/ciphertext/readback suites; same-host multi-process Chrome product flow: signed Offer → explicit Provider import → encrypted browser playback → explicit restore → read-only HLS/object retrieval with fixture SHA-256 comparison; final current-capability publication transaction race tests; WebKit encrypted playback fixture | **PARTIAL**. Restore requires HTTPS, Local `recording.export`, current exact `archive.restore`, fresh/fail-closed authority, explicit plaintext consent, and publishes only a verified no-replace copy after authority and tombstone transaction checks. It never mutates canonical archive/catalog. A later remote tombstone cannot recall already published plaintext; destination-side deletion/retention product controls remain undefined. Independent nodes/networks, external TURN, Docker/storage, physical mobile and independent security acceptance remain open. |
| M6 | OwnerSubject claim, capability 발급/위임/폐기, 권한 신선도, transfer/rekey | `internal/authority`, `internal/lease`, `internal/server/routes_owner_authority.go`, `web/src/components/settings/global-identity.tsx`, peer command authorizer; `PROTOCOL_AUTHORITY_V1.ko.md` | Authority event/fork tests; transfer and rekey route→IPC→Engine→durable history normal/race tests; `Authority.Store.AuthorizeChainAndRun` revocation-vs-publication ordering test; FederatedAuthority refresh-before-lock wiring | **PARTIAL (local product paths exist)**. Current exact grant chain is re-resolved under the OwnerSubject mutation lock across final restore publication, ordering local revoke/transfer before or after that publication. Witness freshness is the latest successful local verified observation, not global consensus. The recipient browser verifies history and demonstrates post-transfer playback on one host. A completion record alone cannot prove that an independent recipient opened its envelope. Independent node freshness and transfer/rekey convergence remain open. Local RBAC remains a separate management boundary. |
| M7 | 명시적 Provider consent, checkpoint/readback, lease 갱신·만료, tombstone 전달/정리, provider capacity reservation | `internal/lease`, `internal/replication`, `internal/peerapi`, `cmd/control-plane/peer_sessions.go`, `internal/systemsettings`, `internal/server/routes_settings.go`; `PROTOCOL_REPLICA_LEASE_V1.ko.md` | lease provider-capacity 경계·동시 수락·local/outbound Node 구분·reopen/reconfigure 및 peer API rejection tests; bounded Owner policy offer planning/생성/idempotency; tombstone report 이후 source ACK 저장 실패·store reopen·정확한 재전송 orchestration 회귀; 관련 normal/race; 이번 dirty tree의 실제 3-process Chrome E2E가 Control Plane API에서 signed Offer를 수신하고 explicit import 후 ciphertext를 durable하게 읽어 active lease로 완료 | **LOCALLY VERIFIED (provider reservation + bounded automatic offer coordinator + active replica scrub/reallocation logic)**. `replication.provider_capacity_bytes`는 durable local setting이며 `0`은 기존 호환을 위한 unlimited, 변경 적용은 Control Plane restart 후다. 현재 Node ID가 Provider인 lease의 명시적 수락만 원자 예약하고 outbound lease와 source receipt는 로컬 cap에서 제외한다. Control Plane은 source의 active outbound lease를 bounded cadence로 full ciphertext readback하며, 두 번 연속 완전한 digest mismatch일 때만 lease failure와 relocation grace 이후 대체 Offer를 기록한다. 기존 Provider 객체/reservation은 deletion authority 없이는 삭제·반납하지 않고 새 Provider 수락도 명시적이다. **검증 범위:** Control Plane reconciler 시험은 실제 OwnerSubject `DurableAuthority`, lease stores, Provider tombstone persistence, signed deletion report 및 source-store reopen을 사용한다. 첫 ACK 저장 실패 후 같은 tombstone이 재전송되고 Provider replay가 idempotent하며 ACK가 수렴하는 것을 확인한다. 새 E2E는 같은 호스트의 실제 Go 프로세스와 로컬 HLS fixture 수집이며 독립 운영 노드·WAN이 아니다. planner 회귀는 이전 Snapshot의 종료 Lease가 새 Snapshot의 Offer를 최대 30일 지연시키던 교차 Snapshot 유예 적용을 막고, 동일 Snapshot 유예는 유지한다(`cmd/control-plane/replica_offer_reconciler_test.go`; Control Plane normal/race 및 race 반복 통과). 같은 호스트의 실제 피어 간 손상 복구는 아래 Chrome 시험에서 확인했다. Provider 물리 quota/NFS, 독립 노드·WAN 장애 및 물리 삭제 증거는 미완료. |
| M8 | 여러 노드의 archive 탐색, 권한 기반 재생, 브라우저 복호화 | `web/src/components/remote-archive-browser.tsx`, peer archive API, WebCrypto/MSE, `internal/server/routes_replica_inbox_peerapi_integration_test.go` | Vitest/typecheck/lint/build 및 WebKit encrypted fixture play/seek; 실제 Go API를 사용하는 Chrome 교차 신원 E2E: 별도 Core 프로세스·Identity·Node Key 2개, 독립 TLS Discovery store 2개, Pion Node-Key 인증, 서명 capability, 제품 Archive UI, Passkey 세션 키·DEK envelope, 암호문 다운로드·브라우저 복호화/play/seek 및 revoke 후 거부까지 1/1 통과. dirty tree에서 same-identity 3-process encrypted import E2E 1/1 통과 | **LOCALLY VERIFIED (same-host multi-process + browser)**. 서로 다른 장비/네트워크, 외부 NAT/TURN, physical iPhone Safari, 장시간 스트림/reconnect 및 운영 환경은 미검증. 독립-node acceptance는 아님. |
| M9 | RC12 데이터 migration, 재시작/rollback, Docker·filesystem 배포 | `internal/server/rc12_upgrade_compatibility_test.go`, `internal/server/archive_snapshot_rc12_recovery_test.go`, `internal/systemsettings/rc12_compatibility_test.go`, `scripts/install.py`, `docs/DEPLOYMENT.md`, `docs/DEPLOYMENT.ko.md` | 이전 후보 run `45891710178`(SHA `a9c0fd2`)와 별도로, 최신 `dd3da95af87c2e03bc14267f893602d72bccfeac`의 Linux GitHub Actions run `46604744689`에서 게시된 RC12 Docker 이미지 설치→정확히 고정된 v0.2 후보 업그레이드, health/readiness, generation identity, Owner session, canonical archive fixture, adapter/storage pin, 반복 실행 및 container recreation 보존 통과 | **PARTIAL**. 격리 Linux runner의 RC12 fresh install→후보 upgrade/restart 경로는 `dd3da95`에서 통과했다. 설치기 단위시험은 activation 이후 readiness 실패에서 generation `committed` 또는 `unknown`이면 구 이미지 미기동, pending candidate 및 데이터 보존, 동일 RC12 pin 재시도의 forward recovery를 검사한다(50 tests, 1 Docker integration skipped). 실제 사용자 RC12 백업 복원/migration, NFS/운영 filesystem 및 independent backup restore는 미검증. |

## 실행 증거

- M2/M6 `39247be5` 로컬 Go 가상 시계. Discovery 조회 중 1초가 경과하면 만료 경계의 nonce 결속 Ed25519 서명 2개가 수락되던 문제와 OwnerSubject 이력 검증 지연 누락을 각각 재현했다. 수정 후 기한이 지난 응답 거부 및 같은 지연에서 새 영수증 수락 확인. `go test -race -count=10 -run 'TestFederatedResolverChargesDiscoveryTime|TestSynchronizeFederatedAuthorityImportsCurrentHistory' ./internal/authority` 성공. 신원 시험은 같은 프로세스의 HTTP transport, OwnerSubject 시험은 시각을 검사하는 verifier fixture다. 독립 운영자나 전역 최신성을 증명하지 않는다.
- `42aa13cc` [CI 6/6](https://github.com/integrated-recorder/core/actions/runs/50806112378), [Linux Docker 2/2](https://github.com/integrated-recorder/core/actions/runs/50806112340) 성공. 동일 호스트 Chrome 복제·복원·폐기·tombstone·재시작 및 재키잉·소유권 이전은 별도 시나리오로 확인했다.

- M7 `6148a10b` 로컬 Go fixture. 이전 키 세대가 bundle에만 남은 상태에서 임시 파일 검사 실패 후 Store를 다시 열어 삭제 재시도. 수정 전 성공 응답에도 이전 암호문이 남았고, 수정 후 두 세대 모두 제거됨. 저장 경로 교체 시 키 삭제 전 거부. `go test -race -count=10 -run 'Tombstone|Erase' ./internal/replication`, lease·replication·peerapi·replicacoordinator race, replication vet, 전체 build 통과. 파일 시스템의 안전 덮어쓰기나 과거 색인이 이미 유실된 고아 객체의 삭제는 입증하지 않는다.
- `8e63f252` [CI 6/6](https://github.com/integrated-recorder/core/actions/runs/50803547880), [Linux Docker 2/2](https://github.com/integrated-recorder/core/actions/runs/50803547870) 성공. RC12 전환과 tmpfs 재시도, 격리 Docker 네트워크 연결 확인.

- M7 `f6f9f549` 로컬 `go test -race -count=1` (internal/replication, internal/peerapi), replication vet, 전체 build 성공. 마지막 checkpoint 영속화와 임시 링크 제거 사이의 중단 상태를 파일로 재구성한 뒤 store를 다시 열었다. 재다운로드 없이 활성 lease 및 객체 검증 후 잔여 링크를 정리했고 다른 lease와 symlink 보호도 확인했다. 실제 전원 차단 시험은 아니다.
- `f6e8f88a` [CI 6/6](https://github.com/integrated-recorder/core/actions/runs/50801474409), [Linux Docker 2/2](https://github.com/integrated-recorder/core/actions/runs/50801474475) 성공. `TestCiphertextResumeOnFullTmpfs`와 `TestRestoreRetryOnFullTmpfs` 실행 로그 확인. RC12 `d4a14d4f`에서 전환 및 오프라인 복구 통과. 이후 임시 링크 정리 수정에는 이 결과를 승계하지 않는다.

- M7 `7bb66559`, `17917988` 로컬 `go test -race -count=1 ./internal/replication` 성공. 디스크 부족 시 단일 링크인 비공개 임시 파일에서 미확정 꼬리만 회수하고 용량 재검사. 부족하면 입력을 읽지 않고 확정 prefix 보존. 최종 체크포인트 전달 실패 전 임시 링크 제거, 재시도 시 완료 객체 재다운로드 없음. Linux tmpfs 실증은 별도이며 실제 NFS 장애를 입증하지 않는다.
- `5edaee95` [CI 6/6](https://github.com/integrated-recorder/core/actions/runs/50798265405), [Linux Docker 2/2](https://github.com/integrated-recorder/core/actions/runs/50798265408) 성공. 격리된 RC12 복구 시험이며 실제 운영 데이터 전환과 구분한다.

- M2/M6/M8 `57844c0a` macOS arm64. 서명된 공급 노드 폐기 후 연결을 유지한 HTTP fixture에서 수정 전 공급자 목록 잔류와 head·manifest·epoch·envelope·object 요청의 피어 호출을 재현했다. 테스트 피어 응답이며 실제 원격 데이터 유출 증거는 아니다. 수정 후 조회 grant를 보존하며 공급자 제외 및 409 거부를 확인했다. 타 신원 폐기는 두 인프로세스 Discovery 저장소와 시험 Witness를 사용했다. `go test -race -count=3 -run '^TestPeerArchiveHead|^TestArchiveControllerPin' ./internal/server`, 관련 vet, 전체 빌드, `IR_E2E_REKEY_TRANSFER=1 IR_E2E_BROWSER_CHANNEL=chrome npm run test:e2e:replica-lifecycle` 통과. Chrome은 동일 호스트의 정상 이전·재키잉 및 공급 grant 폐기 시험이다. 동기화 중 신원 변경과 위임 폐기 경쟁은 Go 시험 범위다.
- M3/M9 `fb7edcee` [CI](https://github.com/integrated-recorder/core/actions/runs/50794941393) 6/6 및 [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50794941512) 2/2 통과. RC12 격리 설치, 후보 전환, 재시작 및 오프라인 복원 시 인증서 고정 HTTPS API의 번들 세대와 영속 레지스트리 대조를 포함한다. 서로 다른 물리 노드에서의 외부망 검증은 남아 있다.

- M3/M9 `164bf81c` 경로 관찰 도구의 `--bundled` 검사. macOS arm64 `cd web && node --test scripts/observe-peer-route.test.mjs` 5건 및 ESLint 통과. 세대 전환, 버전·역할 불일치, 중복 활성 세대 거부는 합성 응답으로 확인했다. 실제 외부망 관측은 남아 있다. `e717d049`의 Docker 검사는 원래 RC12 인증서를 각 연결에서 대조한 뒤 관리 API와 영속 세대 ID를 비교한다. 로컬 Python UpgradeSettingsTests, UpgradeCredentialTests, DiagnosticStartupClassificationTests 6건 통과.
- `5cf0e30e` [CI](https://github.com/integrated-recorder/core/actions/runs/50793121879) 6/6, [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50793122016) 2/2 통과. 공급 기한 검사 포함, 위 세대 교차 검증 추가 이전이다.

- M5/M6/M8 `8dc155a1` macOS arm64. 공급 기한 누락·만료 직후 복원 POST 시도와 대체 공급자 기한 종료 후 DEK 잔류를 재현했다(수정 전 Vitest 3건 실패). 수정 후 전체 Vitest 405/405, 타입 검사·린트·빌드, `go test -race -count=2 -run 'TestTransferSessionKeyRequiresConcurrentSupplierAndViewGrants|PeerArchive' ./internal/peerapi ./internal/server`, Chrome `IR_E2E_REKEY_TRANSFER=1 IR_E2E_BROWSER_CHANNEL=chrome npm run test:e2e:replica-lifecycle` 통과. 공급 기한 경계는 단위 시험, 정상 소유권 이전 및 공급 폐기는 동일 호스트 다중 프로세스 시험이다. 브라우저의 타이머 지연과 미관측 원격 변경에 대해 즉각적인 회수를 보장하지 않는다.
- `ee460520` [CI](https://github.com/integrated-recorder/core/actions/runs/50790416925) 6/6 및 [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50790416602) 2/2 통과. 공급자 폐기 반영 후 기한 검사 추가 이전 기준이다.

- M5/M6/M8 `69ed5ae2` macOS arm64. 이전에는 재생 탭 자체를 관리 화면으로 전환해 폐기 효과를 구분할 수 없었다. 별도 탭에서 이전 제어자의 공급 권한을 폐기한 후에도 재생 탭의 영상 주소가 15초 이상 남고, 공급 권한이 사라진 직후 복원 요청을 시도하는 단위 시험도 실패했다. 수정 후 `IR_E2E_REKEY_TRANSFER=1 IR_E2E_BROWSER_CHANNEL=chrome npm run test:e2e:replica-lifecycle` 1/1 통과. 조회 grant 유지, 공급 후보 제외, 재생 종료, 영상 주소·키 세대 표시 제거, 기존 head·manifest·암호문 요청 거부를 확인했다. 로컬 TURN/WebKit 수신기 1/1, Vitest 402/402, 타입 검사·린트·빌드 및 `go test -race -short -count=1 ./internal/server ./internal/peerapi` 통과. 동일 호스트에서 관측한 폐기이며 이미 전달한 바이트의 원격 회수나 전역 최신성을 보장하지 않는다.

- `58fa639d` [CI](https://github.com/integrated-recorder/core/actions/runs/50788412163) 6/6, [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50788412206) 2/2 통과. 공급자별 권한 검사 추가 이전 기준이다.
- M5/M6/M8 `a21e2627` macOS arm64. 기존 브라우저에서 사전 확인 응답과 같은 시점에 조회·복원 권한 또는 연결이 사라져도 복원 POST를 시도하고, 수신 노드 교체 뒤 미제출 복구 자료가 남거나 Passkey 결과를 전송하는 경우를 재현했다. 서버 게시 성공을 관측한 것은 아니다. 수정 후 원격 브라우저 Vitest 88/88, 전체 401/401, 타입 검사·린트·빌드 통과. `IR_E2E_RELAY_ONLY=1 IR_E2E_WEBKIT_RECEIVER=1 IR_E2E_BROWSER_CHANNEL=chrome npm run test:e2e:replica-lifecycle` 1/1 통과. 동일 호스트 다중 프로세스와 로컬 TURN, WebKit 수신기 범위다. 미관측 원격 폐기나 실기기 검증을 포함하지 않는다.
- M9 `3c4b8d40` [CI](https://github.com/integrated-recorder/core/actions/runs/50784360657) 6/6, [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50784360788) 2/2 통과. 격리 RC12 업그레이드 및 오프라인 복구에서 볼륨·아카이브·핀·세션·릴레이·HTTPS 인증서·307 readiness 확인. 실제 운영 데이터 검증은 남아 있다.

- M9 `42cc2ff2` macOS arm64 Python 3.9.6. 자체 서명 HTTPS로 307 전환하는 격리 HTTP 서버에서 기존 설치기는 setup-status 검증 실패, 수정 후 동일 시나리오에서 ready (Compose 공개 인증서 응답만 대역). `python3 -B scripts/test_install.py` 58 통과, 로컬 Docker 1 생략. TLS·HTTP API·runtime-host 일반/race와 전체 vet/build 통과. IPv6 사용자 지정 포트 이중 괄호는 Go listener 시험에서 재현 후 수정. 복원된 컨테이너의 307 설치 검증은 이 SHA의 로컬 결과에 포함하지 않는다.
- M9 `fe704f52` [CI](https://github.com/integrated-recorder/core/actions/runs/50782377157) 및 [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50782377138) 통과. RC12 자체 서명 인증서 원본 DER·파일 권한과 기존 Owner 세션·CSRF 쿠키를 후보 이미지, 재생성, 독립 볼륨 복원 후 TLS로 검증했다. HTTP 리다이렉트는 이 시험에서 꺼져 있었다. 실제 사용자 백업 또는 외부 인증기관 검증은 아니다.
- M7/M8 `c95ee45e` [CI](https://github.com/integrated-recorder/core/actions/runs/50779868104) 6개 작업 및 [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50779868149) 2개 대상 작업 통과. 양측 계약 갱신을 포함한 브라우저 시험은 동일 호스트 프로세스에서 실행했다.

- M7/M8 `14e417bd` macOS arm64, 동일 호스트의 별도 Recorder 시험 프로세스와 Chrome. `cd web && IR_E2E_BROWSER_CHANNEL=chrome IR_E2E_REKEY_TRANSFER=1 npm run test:e2e:replica-lifecycle` 1건 통과(2.4분). 실제 HLS 캡처와 공급자 수락 후 Owner가 UI에서 최소 복제본 1 정책을 서명하고 공급자가 동기화한다. Control Plane과 공유하는 `internal/replicacoordinator.NewRenewalPass`를 양쪽에서 실행해 같은 계약·snapshot·키 세대가 양측 active로 하루 넘게 연장된 뒤 재생·복원·재키잉·소유권 이전까지 확인했다. 시험 한정 최초 서명 기간 1시간, 주기 2초. 기존 계약과 시계는 수정하지 않는다. 실제 장기 보존·외부망·물리 기기 검증 제외.
- `5cbf89d5` [CI](https://github.com/integrated-recorder/core/actions/runs/50777813697) 및 [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50777813693) 통과. RC12 격리 설치에서 업그레이드 및 재시작 후 기존 세션과 별개로 Viewer가 원래 암호로 새 세션을 만들고 동일 사용자로 인증되는지 검사한다. 이후 갱신 E2E 변경에는 이 결과를 승계하지 않는다.

- M0/RC12 캡처 회귀. [차단된 첫 요청](https://github.com/integrated-recorder/core/actions/runs/50748761596) 및 [403 전 재조회](https://github.com/integrated-recorder/core/actions/runs/50750601326) 실패를 임시 시험 오버레이로 요청 순서를 제어해 재현했다. `a481fe5e`는 첫 HTTP 처리와 후속 응답을 동기화했다(일반 30회, race 20회). `6cc50d6a`는 403 즉시·지연 응답 각각 일반 및 race 20회 검증했다. 새 목록 요청 이후 이전 주소 재사용, 중복 미디어, 바이트·순서 손상은 계속 거부한다. 제품 수집 코드는 변경하지 않았다.

- `135afda5` [Linux WebKit 수신 시험](https://github.com/integrated-recorder/core/actions/runs/50747116433/job/156595353593), Chrome 다중 프로세스, Go race, 프런트엔드, Production E2E 성공. 일반 Go에서 `TestReplicaSourceCapture`의 수명주기 충돌이 발생했다. 변경 전 Mac 100회에서 자연 재현되지는 않았다. `a4b22c86`에서 ENDLIST 완료와 워커 종료 사이를 모사했다. 기존 10초 이내 단독 충돌만 다시 확인하며 영속화 오류는 즉시 반환한다. 실제 HLS 캡처·봉인 및 모사 시험 일반 100회, race 20회 통과. 제품 봉인 조건은 변경하지 않았다.

- M8 `48506a78` [Linux WebKit](https://github.com/integrated-recorder/core/actions/runs/50745485137/job/156590188691)에서 HTTPS 수신 브라우저가 Credential Management API 없이 제안 조회와 복제에 성공했다. 재생 위치 0초에서 실패했다. 시험이 기존에 무시하던 play() 거부를 전달하고 미디어 준비 후 재생을 시작하도록 변경했다. Mac WebKit 직접 및 로컬 TURN에서 재생·탐색·재접속·복원·폐기·재시작을 확인했다.

- M7/M8 `427b1244` [CI](https://github.com/integrated-recorder/core/actions/runs/50743876622)에서 RC12 일반·race 및 Chrome 제품 경로 통과. 별도 Linux WebKit 작업은 복제 제안 조회 응답을 받지 못했다. `66bba7b8`에서 HTTPS 수신에만 불필요한 Credential Management API 의존성을 제거했다. 신원 위임, 대상 권한, 명시적 동의, Passkey 등록·로그인 조건은 유지한다. 해당 API가 없는 경우와 안전하지 않은 컨텍스트를 포함한 프런트엔드 350개 시험 및 Mac WebKit 직접·로컬 TURN 통과. Mac 엔진은 이 API를 제공하므로 API 부재는 단위시험에서 별도로 재현했다.

- `b7707a2f` [CI](https://github.com/integrated-recorder/core/actions/runs/50741806703)에서 RC12 원본 첫 시퀀스 10을 0으로 표시한 회귀가 발견됐다. `284bc90f`에서 타임라인 정렬과 첫 원본 시퀀스를 분리했다. 기존 RC12 암호화·복원 시험을 수정하지 않고 일반 및 race 각각 3회 통과했다. Mac WebKit 직접·로컬 TURN 각각 통과. 별도로 Linux WebKit 수신 시험이 제한 시간에 도달해 작업을 분리하고 대기 단계별 진단을 추가했다.

- `8d12d873` [CI](https://github.com/integrated-recorder/core/actions/runs/50737545074) 5개 작업 성공. [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50737545106) 격리 직접·릴레이 및 RC12 설치 후 후보 업그레이드 성공, 과거 진단 작업 4개 제외.
- M2 `f4634cfa` 로컬 HTTPS Witness 3개 중 둘이 기록한 후 한 곳을 이전 상태로 복원했다. 최신 피어 응답 시 충돌, 그 피어가 오프라인이면 자기 표를 제외해 정족수 부족으로 복원 거부. `TestProductionHTTPClientAgainstIndependentWitnessServices` race 3회 성공. 운영자가 복원 노드의 격리를 우회하면 이전 헤드를 기대하는 클라이언트에 전역 최신성을 보장할 수 없다.
- M5/M8 `7e1cfcea` 복원·원격 HLS 재생 순번 및 불연속, 트랙별 초기화 맵 처리. macOS arm64에서 복원 race 3회, 프런트엔드 348개, 타입·린트·빌드 통과. 기존에 게시된 복원 파일은 다시 쓰지 않는다.
- M8 `78be2def` 동일 Mac의 Chrome 소스와 Playwright WebKit 2359 수신 노드. `cd web && IR_E2E_BROWSER_CHANNEL=chrome IR_E2E_WEBKIT_RECEIVER=1 npm run test:e2e:replica-lifecycle`로 제품 UI 등록, 승인, 복제, 복호화 재생·탐색, 재접속, 복원, 폐기, 재시작 통과. 중간 빌드 한 번은 연결 해제 직전 Chrome 페이지 종료로 실패했다. 원인 미확정. 로컬 TURN은 `IR_E2E_RELAY_ONLY=1`을 함께 지정한다. iPhone 13 화면 에뮬레이션이며 실제 Safari, 외부 TURN, 별도 물리 노드의 증거는 아니다.

- `b800c933` [CI](https://github.com/integrated-recorder/core/actions/runs/50733677757) 5개 작업 성공, [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50733677892) 직접·릴레이 연결 및 RC12 업그레이드 성공. 다음 두 검증은 이후 수정한 코드에서 로컬로 실행했다.

- M7 `2d6431fc` 수락 응답 유실. `TestAuthenticatedPionSessionServesCapabilityCheckedSnapshot`에서 Provider만 두 번째 제안을 수락하고 원본 노드가 tombstone을 발행하면 기존에는 세 시나리오 모두 전달 기록이 거부됐다. 변경 후 같은 신원·교차 신원·갱신 후 손상 사례에서 저장소를 다시 열고 수령 확인을 재처리했다. 로컬 Pion 통합과 잘못된 제안 해시·시각·서명을 거부하는 Lease 시험을 race로 각각 3회 통과했다. 외부망과 물리 삭제는 검증하지 않았다.
- M6 `57d85942` 재게시. `TestOwnerAuthorityMutationPublishesHistoryToEveryConfiguredMirror`에 설정 권한 없는 세션과 일부 미러 실패를 추가했다. 두 경우 모두 Witness 게시가 발생하지 않았다. 로컬 race 3회 통과.

- `30567327` [CI](https://github.com/integrated-recorder/core/actions/runs/50731811079) 프런트엔드·프로세스·브라우저 성공, Fast Go 일반·race 실패. [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50731811024) RC12 전환과 direct/relay 통과. M7의 HTTP fixture에서 리비전과 초기 progress를 생략해 새 수락 경계에서 pending이 유지되는 현상을 로컬 재현했다. `145cac21`에서 불명확한 경우와 완전한 이력 양쪽을 검사하고 일반·race 3회 통과.
- M3 같은 실행의 하위 프로세스 종료 실패는 이전 구현의 자연 반복 80회로 재현되지 않았다. 실제 Pion SCTP를 먼저 중지한 회귀시험에서 닫힌 스트림에 reset을 보내는 오류를 확인했다. 단순 종료 순서 변경은 반복 시험에 실패했다. PeerConnection 소유 채널의 중복 종료를 제거한 뒤 별도 프로세스 TURN 및 조기 SCTP 종료를 함께 race 10회 통과했다. 원격 실패의 최초 내부 오류는 기록되지 않아 동일 원인인지는 미확정이다.

- M6 재게시. `TestOwnerAuthorityMutationPublishesHistoryToEveryConfiguredMirror`는 미러 부분 실패, Witness 실패, 저장소 재개방, CSRF·head 불일치 차단, 동일 head 재시도, 감사 및 저장 중 이력 변경을 검사한다. API 분류와 함께 macOS race 3회 통과. 동일 호스트 Chrome 이전 시나리오에서 재게시 후 순번·해시 보존과 소유권 이전을 검증했다. 실제 외부망 장애 재현은 미실시.
- M7 `2405732f` 수락 없는 삭제 보고의 영속화 차단, 제안 만료 시 예약·삭제 보고 경계 검사. lease·peerapi·control-plane race 통과. 기존 손상 파일을 자동 복구하지 않는다.
- M8 `f3e29c53` 트랙 전환 중 연결 단절과 명시적 0초 탐색을 구분한다. 프런트엔드 전체 단위시험 345개 통과. 해당 시점의 단절은 모의 플레이어에서 확인했으며 실기기 재현은 미실시.
- `34bdddd703dc871e8bbb73e7c71840c68556a174` [CI](https://github.com/integrated-recorder/core/actions/runs/50729546974) 5개 및 [Docker](https://github.com/integrated-recorder/core/actions/runs/50729547045) 2개 성공. 이후 변경은 별도 검증한다.

- M6/M7 `8658e7e0` 만료된 Witness 사전 검사 재현 후 `TestReplicaInboxHTTPImportsCrossIdentityCiphertextThroughPeerAPI` race 3회, lease/peerapi/replication race, vet/build 통과. 사전 검사와 실제 변경의 최종 검증은 별개다.
- M6/M8 권한 발급 직전 화면의 이력과 현재 이력이 다르면 서명을 중단한다. 화면 단위시험 포함 339건 통과. 동일 호스트 Chrome 소유권 이전 시험은 변경 중 한 번 409를 반환했으며 세부 원인은 미확정이다. 안전한 오류 코드 진단 추가 후 재실행과 서명 전 검사 추가 후 재실행은 통과했다. HTTP 캐시 우회 추가 후에는 새 SHA의 CI로 확인한다. 조회와 서명 사이 다른 작성자가 갱신하면 여전히 서버의 fork 동결 규칙이 적용된다.
- `69b5703c67620d0d3f63fc17e8d745b0227f93be` [CI](https://github.com/integrated-recorder/core/actions/runs/50727973500) 5개 성공, [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50727973520) RC12 전환 및 direct/relay 성공. 독립 운영망 증거는 아니다.

- M3 외부망 관찰 도구 `web/scripts/observe-peer-route.mjs`의 입력·응답·경로·재연결 단위시험 4개 통과. 절차는 PROTOCOL_DISCOVERY_V1 문서 참조. 실제 외부망 시험 미실행.
- `f9c72d166079dfd96329d0d8fb51966caa8fa99e` [CI](https://github.com/integrated-recorder/core/actions/runs/50726254094) 5개 성공, [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50726254083) 개발 브랜치 대상 2개 성공. 이후 변경에는 별도 검증 필요.

- M2/M6/M7 Witness 정족수. 수정 전 Go와 installer 모두 독립된 2/4 두 집합을 허용했다. `TestQuorumsMustIntersect`는 4~16개 키에서 비과반을 거부하고 과반을 수락한다. `internal/witnessservice/http_integration_test.go`는 소수만 수락한 후속 이력과 오프라인 상황을 구별한다. 로컬 Witness 3개 패키지 race 통과, 설치기 56개 통과·Docker 1개 제외. 운영자 독립성, 과거 상태 복원이나 이중 서명에 대한 합의 보장은 없다.

- M2 `a42714e6`의 `TestPublicationRetryRequiresFreshQuorumAfterPartialAcceptance`는 각기 다른 Witness의 단독 응답이 클라이언트 재생성 후 합산되지 않으며 새 quorum과 서명된 조회가 필요함을 확인한다. 메모리 Witness fixture이며 실제 Witness 디스크 롤백 검증은 아니다.
- M8 `878f92c4`의 원격 브라우저 테스트는 grant 교체 및 이전 스냅샷 조회 중 기존 선택에 대한 키 요청을 제한한다.
- M6 반복 소유권 이전. `TestRepeatedTransferRejectsPreviouslyAcknowledgedRekey`는 첫 번째 수신자에게 다시 이전할 때 예전 완료 증거를 새 이벤트로 서명해도 거부하고 정상 키 회전과 이력 증가·중복 재시도를 허용한다. `f9c72d16`에서 회귀 재현 후 수정본 race 10회 통과. 브라우저 수신 파일은 출발 정책 세대를 묶는 v3이며 v1/v2는 거부한다. 프런트엔드 339건, typecheck/lint/build, 임시 소스 복사본에서 `IR_E2E_BROWSER_CHANNEL=chrome IR_E2E_REKEY_TRANSFER=1 npm run test:e2e:replica-lifecycle` 1건 통과. 같은 Mac의 다중 프로세스와 로컬 미디어로 최초 이전을 검증했다. 반복 이전 자체는 서명 저장소 시험 범위다.
- `f9c72d16`의 [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50726254083)에서 RC12 설정 보존 업그레이드와 격리 Direct/Relay 통과, 과거 4개 시나리오 제외.

- M6 재키잉 파일. 수신 브라우저가 전체 이력 검증 직후 별도 도메인으로 증거를 서명하고 완료 전 파일 변조를 검사한다. `global-identity.test.tsx`의 정상·무서명·변조 및 `authority.test.ts`의 범위 변경 시험 포함 프런트엔드 336건, typecheck/lint/build 통과. 개발용 무서명 v1 파일 호환 제한은 `PROTOCOL_AUTHORITY_V1.ko.md` 참조. 악의적인 수신자의 실제 복호화를 증명하지 않는다.
- M7/M9. `86f49b48`·`200c399f`에서 범위 읽기 중 만료·위임 및 연결 후 삭제 결정 변경을 확인한다. Control Plane short 일반·race 및 vet 통과. `e422dc32`에서 RC12 무결성 검사 동시성 설정과 재시작 필요 상태를 Docker 전환 하네스에 추가했다. 로컬 Python 2건 통과, Docker 5건 제외.
- `98530e9c` [CI](https://github.com/integrated-recorder/core/actions/runs/50724781757) 5개 성공, [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50724781905) 대상 2개 성공·과거 시나리오 4개 제외. 이후 변경에는 승계하지 않는다.

- M7 자동 복제 재개 (조정기 단위). `TestReplicaTransferRechecksAfterConnection`은 연결 중 권한·계약·Tombstone 변경, 조회 중 만료 및 취소 등 12개 조건에서 import 호출을 차단한다. `TestReplicaTransferReconcilerRotatesBoundedRetriesAndRequiresCurrentCapability`는 앞선 전송 지연으로 만료된 다음 작업을 건너뛴다. `go test -race -count=50 ./cmd/control-plane -run TestReplicaTransfer` 통과. 실제 WAN 지연이나 하위 저장소의 최종 게시를 검증하는 시험은 아니다.

- M6/M7 삭제 결정 영속화 (로컬). `TestReplicaTombstoneRouteRejectsRevocationDuringSignatureCheck`에서 서명 확인 중 두 번째 권한 저장소 핸들이 폐기 이벤트를 기록한다. `7cc0ff43`에서는 HTTP 200·결정 1건·전달 1건, 수정 후 403·0건·0건. `TestTombstoneRequiresAuthorityThroughPublication`은 생성/수신 양쪽의 권한 폐기와 Witness 준비 거부를 주입한다. 두 테스트 `go test -race -count=3` 통과. 로컬 권한 잠금과 관측한 체크포인트 범위에 한정하며, 미수신 원격 폐기나 물리 삭제를 입증하지 않는다.

현재 추가 M7 보완: 교차 Identity 피어의 복제 Offer 조회 및 명시적 import API를 연결했다. 수신 신원은 요청 본문이 아니라 고유한 인증 peer session에서 얻고, 양쪽 Identity freshness와 Node 위임, 원격 OwnerSubject의 archive claim 및 수신 Node 대상 현재 Capability를 재검증한다. UI는 연결된 신원/Node와 동기화된 OwnerSubject를 선택해 사용자가 직접 Offer를 조회·수락하도록 하고 모호한 중복 세션은 경고하며 숨긴다. 서로 다른 서명 Identity 2개와 Discovery mirror 2개 fixture에서 offer scope, remote Node revocation 및 ambiguous session 거부를 확인했다. 갱신된 Lease의 재시작 source verification이 최초 Offer 만료 뒤에도 provider-receipted 갱신 만료까지 유지되도록 transfer reconciler도 수정했다. 전체 Go short/race, `go vet`, `go build`, 웹 60 files / 290 tests, typecheck, lint, production build 통과. 이는 fixture 및 local product 경로 검증이며 독립 Recorder 네트워크 전송, 실제 import HTTP/UI E2E, 외부 Discovery 운영 acceptance는 미완료이므로 M7은 LOCALLY VERIFIED 범위로만 남는다.

추가 M7/M9 경계 보강 (기준 `4d0015355dd999726be53246555ea93fd1797d24` 위의 검증된 작업 트리): 교차 Identity의 인증·freshness·capability 검증을 통과한 명시적 replica import를 실제 HTTP handler까지 실행하는 회귀시험에서 완료 뒤 응답이 비어 있음을 재현했다. 원인은 제품에서 사용하는 `replica_import_completed` 등 mutation audit 유형이 management allowlist에 없어 감사 append가 실패한 것이었다. 모든 현재 server mutation audit 유형을 allowlist에 추가하고 저장 테스트를 보강했다. 회귀시험은 fake peer transport 경계만 대체하며 실제 import HTTP 응답, scope, HTTPS 및 감사 결과를 검증한다. RC12 migration fixture에도 기존 local Owner/archive가 새 Global Identity 생성만으로 OwnerSubject claim으로 자동 승격되지 않고 authority 검사에서 거부되는지 확인을 추가했다. 변경 후 `go test -short -count=1 ./...`, `go test -race -short -count=1 ./...`, `go vet ./...`, `go build ./...`, `git diff --check` 통과. 이 검증은 실제 독립 노드/네트워크·Docker migration acceptance를 대체하지 않으며 해당 게이트는 계속 미완료다. 후보 SHA 변경 후 원격 CI가 필요하다.

복구 파일 임시 버퍼 위생 (`1da78d218a7672bdc52de15c864d27c8cd7d17c0`, CI run [45754537493](https://github.com/integrated-recorder/core/actions/runs/45754537493)): Global Identity 복구와 원격 Archive 복호화의 파일 입력 경로가 정확한 크기를 읽기 전에 확인하고, 디코딩 성공·실패 모두에서 임시 `ArrayBuffer`를 지우도록 했다. valid/invalid backing buffer zeroing 및 oversized file의 선거부 테스트를 추가했다. Vitest 60 files / 291 tests, typecheck, lint, build, encrypted peer playback WebKit fixture 1/1 통과; GitHub의 Fast Go checks, Fast Go race, Frontend checks, Production process E2E 모두 통과. 이 변경은 브라우저가 소유한 원본 `File` 저장소의 삭제를 보장하지 않으며 하드웨어 키 저장소·실기기 및 독립 노드 검증을 대체하지 않는다.

Snapshot canonical-coordinate uniqueness (`9cd303a80a626cb77c52b8636a35ef8ddc5b26e2`): 이전 정렬 규칙이 media timeline ordinal을 먼저 비교해, 동일 source coordinate를 다른 ordinal로 복제한 자기일관성 snapshot을 거를 수 없었다. Validator가 모든 object coordinate 유일성을 검사하고, 악성 fixture가 content hash와 Snapshot ID를 다시 계산해도 `Verify`가 거부함을 확인한다. `GOCACHE=/tmp/ir-v02-go-cache go test ./internal/archivesnapshot ./internal/archiveindex` 및 focused race test 통과. 이는 snapshot 입력 검증을 보강하지만 서로 다른 노드에서의 archive history 수렴이나 실제 transport acceptance를 증명하지 않는다.

Peer session lifecycle recovery (`3d54c4d93feb9ec4301ace944df57f547a370e6c`): 실제 Pion session이 terminal Failed/Closed를 관측하거나 ICE Disconnected가 30초 이상 유지되면 `SessionManager`가 해당 인증 세션을 닫고 제거한다. Connected 복귀는 grace를 초기화한다. 기존 30초 Control Plane 조정기는 새 signaling option과 최신 Identity head로 다시 연결하므로 재연결이 기존 인증·인가를 우회하지 않는다. shutdown에서 monitor 및 Serve goroutine join도 확인했다. focused peerapi/peertransport normal/race 테스트 통과. 상태 전이 회귀와 동일 호스트 fixture 증거이며 WAN/NAT/TURN 및 독립 노드의 실제 장애 수렴을 증명하지 않는다.

Remote playback interruption handling (`1a62cd2a2faf34022434cfafe6e05ad8b6d5143f`): 원격 재생 중 Node 세션이 끊기면 플레이어와 DEK를 즉시 지우되, 사용자가 다시 선택한 동일 capability scope를 임시로 기록해 연결 복구를 구분한다. 재연결 후 capability를 다시 확인하고 복구 자료 또는 Passkey 재인증으로만 재생 재시작을 안내한다. 권한 철회/만료 및 권한 조회 실패에는 별도 fail-closed 메시지를 표시하며 키를 보존하지 않는다. Component test 8개, 전체 Vitest 60 files / 291 tests, typecheck, lint, build 및 Playwright WebKit encrypted peer playback/seek 1/1 통과. 이는 브라우저 엔진 emulation 및 fixture 검증이고 실제 독립 노드의 WAN 재접속이나 물리 iPhone Safari를 증명하지 않는다. Exact-SHA GitHub CI run [45823560255](https://github.com/integrated-recorder/core/actions/runs/45823560255)는 전체 4개 job 성공.

Ambiguous peer identity fail-closed (`af3488b6aa9bc1b89314d5702c43921cf988aa27`): 재생 시작 전 선택 Node에 대응하는 활성 Identity가 정확히 하나인지 확인하며, 재생 중 중복·변경을 감지하면 재생을 중단하고 DEK를 지운다. 단일하고 현재 유효한 peer가 확인되기 전까지 재생 조작을 비활성화한다. 프런트엔드 전체 Vitest 60 files / 291 tests, typecheck, lint, build 및 Playwright WebKit encrypted peer playback/seek 1/1 통과. WebKit 검증은 로컬 fixture/에뮬레이션이며 독립 Node, 실제 WAN 재연결, 물리 iPhone Safari를 증명하지 않는다. Exact-SHA GitHub CI run [45825843314](https://github.com/integrated-recorder/core/actions/runs/45825843314)는 Go, race, frontend, production process E2E 전체 4개 job 성공.

브라우저 백그라운드·종료 시 키 수명 제한 (`1924499401e0a450af713471990d45aa47af9455`, `e719e2c137eb8d220e2bd61dac78c8546e5cbc23`): 권한 polling이 멈출 수 있는 hidden tab에서는 즉시 player/URL/raw DEK/복구 입력/임시 credential을 정리하고, 페이지가 다시 보이면 capability를 갱신한다. 활성 playback grant의 만료시각에도 정리 timer를 둔다. 진행 중인 비동기 인증은 attempt generation이 바뀌면 DEK 설치를 거부하고 버퍼를 지운다. 최종 작업 트리에서 Vitest 60 files / 292 tests, typecheck, lint, build 및 focused WebKit encrypted playback/seek 1/1 통과; focus component test 9개 통과. WebKit은 `1924499`의 앞선 구현에서 실행한 브라우저 fixture이며 hidden-page 복구 입력 경계는 최종 SHA에서 unit test로 확인했다. `e719e2c` exact run [45829481251](https://github.com/integrated-recorder/core/actions/runs/45829481251)은 Fast Go checks와 Frontend checks 성공, race job에서 peer test synchronization 실패. 이는 Pion handshake production 버그가 아니라 synthetic test가 responder `OnMessage` inbox를 initiator 시작 뒤에 설치할 수 있었던 fixture 순서 오류로 분석했다. 수정 `55614855be2238272ab17d1f87962940d89c8982`는 responder bounded inbox를 initiator 전에 설치해 실제 signaling 순서와 맞췄다. 수정 후 local `go test -race -count=100 -run '^TestLocalPeerConnectionUsesBoundedOrderedDataChannel$' ./internal/peertransport`, normal `-count=100` 및 `go test -race -short -count=1 ./internal/peertransport` 통과. Exact-SHA GitHub CI run [45831110919](https://github.com/integrated-recorder/core/actions/runs/45831110919)는 Fast Go checks, Fast Go race, Frontend checks, Production process E2E 전체 4개 job 성공. WebCrypto 내부 non-extractable CryptoKey 복사본은 브라우저 API로 직접 영점화할 수 없으며, 이 조치는 JS 복구 재료와 DEK byte buffer의 수명을 줄인다. 독립 노드/WAN 및 물리 iPhone Safari acceptance는 미실시다.

추가 Pion race fixture 정렬: 문서 갱신 SHA `651b7770a3221348251a46fcc11da9f17d92ac33`의 CI run [45833085892](https://github.com/integrated-recorder/core/actions/runs/45833085892)에서 `peerapi.TestAuthenticatedPionSessionServesCapabilityCheckedSnapshot/same_identity`가 Node-Key 인증 20초 timeout으로 실패했다. 해당 helper도 responder의 control handler를 양쪽 동시 인증 시작 뒤 설치하여 같은 Pion 조기 메시지 유실 창을 갖고 있었다. production signaling과 동일하게 bounded responder inbox를 인증 호출 전에 등록하고 그 inbox를 인증 함수에 전달하도록 정렬했다. 현재 변경 작업 트리에서 `GOCACHE=/private/tmp/ir-go-cache go test -race -count=50 ./internal/peerapi -run '^TestAuthenticatedPionSessionServesCapabilityCheckedSnapshot$'` 통과(50회, race detector 포함). 이 로컬 시험은 같은-host Pion 테스트뿐이며, 수정 SHA의 GitHub CI는 아직 실행 전이다.

Pion fixture의 추가 누락 및 M6 로컬 수직 테스트: `194ef0f26aceb380166fe4f87f492fb39c7538cb`의 GitHub run [45835960527](https://github.com/integrated-recorder/core/actions/runs/45835960527)에서 Go checks, race, frontend, production process E2E 네 작업이 모두 통과했다. 이후 `94fd9c02eb3f5cdbc7ff340571ceb146ebf18556`는 두 snapshot의 실제 암호화 history와 수신 recovery envelope 검증을 OwnerSubject 이중 동의 transfer, fail-closed rekey gate, 권한 epoch 및 durable reopen에 연결했다. 새 테스트 normal/race x10 및 `go test -race -short -count=1 ./internal/replication`은 로컬 통과했다. 그 SHA의 run [45839319796](https://github.com/integrated-recorder/core/actions/runs/45839319796)은 일반 Go, frontend, production process E2E 통과, race 실패: `TestLocalPeerConnectionAuthenticatesNodesFromDifferentIdentities`가 20초 context deadline에 도달했다. 그 직접 Pion fixture도 responder bounded inbox를 인증 동시 시작 후 설치하는 경로가 남아 있어, inbox를 먼저 등록하도록 정렬했다. 해당 수정 commit `9ad63b0f36cd40439da41592b2a40ee362b7b3da`의 exact-SHA GitHub run [45841398093](https://github.com/integrated-recorder/core/actions/runs/45841398093)은 Go checks/race, frontend, production process E2E 네 작업 모두 통과했다. 수정 후 로컬 해당 테스트 race x50, 전체 `internal/peertransport` race-short 및 `internal/peerapi` race-short도 통과했다. M6 테스트는 동일 프로세스/임시 filesystem 및 synthetic in-memory Identity freshness를 사용하는 package integration이며 실제 HTTP/UI, 독립 노드, Federation 또는 외부 네트워크 acceptance가 아니다. Authority는 서명된 수신자 증거의 범위/transfer/key binding을 검증하지만 ciphertext commitment를 자체적으로 재검증하지 않는다.

| 검증 | 대상 | 결과 | 증명하지 않는 것 |
|---|---|---|---|
| `go test -short -count=1 ./...` | 구현 코드 SHA `0b3f882` | 통과 | race, 외부망, Docker 및 실제 노드 acceptance |
| `go test -race -short -count=1 ./...` | 구현 코드 SHA `0b3f882`, 기본 package 병렬성 | 통과 | 실제 외부 네트워크/NAT/TURN 및 독립 노드 간 검증 |
| `go test -race -count=10 -run 'TestPeerConnection(ReconcilerResumesFairBatchAfterRestart|CursorStore|ReconcilerDialsOnlyDelegatedRemoteNodesAndRotatesBatch)' ./cmd/control-plane` | 구현 코드 SHA `0b3f882` | 통과 | 실제 WAN 장애 및 독립 Node process 간 acceptance |
| `go vet ./...` / `go build ./...` | 구현 코드 SHA `0b3f882` | 통과 | Linux multi-arch package 및 공식 release artifact |
| `npm run typecheck`, `npm run lint`, `npm test`, `npm run build` | SHA `e2ba7057`의 `web/` 트리 | 통과; 60 files / 288 tests | Safari Passwords UI 또는 물리 모바일 재생 |
| `node --test protocol/*/vector.test.mjs` | 공유 wire-format vectors | 9 통과 | 독립 구현체·운영 노드 간 상호운용성 |
| `python3 -m unittest test_install` | installer tests | 49 통과 / 1 skip | 실제 Docker daemon 설치 |
| Chromium Global Identity E2E | 로컬 Go backend + virtual authenticator | 통과 | 실제 하드웨어 Passkey 및 두 네트워크 간 discovery |
| WebKit peer playback E2E | iPhone 13 browser emulation + encrypted fixture | 통과 | 물리 iPhone Safari 및 실제 peer network |
| `npm run test:e2e` | production-process browser suite + isolated Go backend | 23 tests 통과; HLS/VOD, auth/setup, RBAC, HTTPS switch, timed events 포함 | Docker installation, independent nodes, WAN/TURN, physical iPhone |
| Pion direct-path regression | `00adc9ced48c2ae828fe5ae4de75868845565403`, macOS development host | `go test -count=20 -run '^TestLocalPeerConnectionUsesBoundedOrderedDataChannel$' ./internal/peertransport` 및 `go test -race -count=20 -run '^TestLocalPeerConnectionUsesBoundedOrderedDataChannel$' ./internal/peertransport` 통과 | 동일 호스트 fixture의 direct UDP 경로만; 독립 호스트, NAT traversal 또는 외부 TURN을 증명하지 않음 |
| Peer process-boundary acceptance | 개발 branch child-process harness, macOS development host | `go test -short -count=1 ./internal/peertransport` 및 `go test -race -short -count=1 ./internal/peertransport` 통과; normal stress x20 / race stress x10 | Control Plane/RBAC/revocation, separate operator/network, WAN/NAT, TURN 운영은 증명하지 않음 |
| Historical GitHub Actions CI | `00adc9ced48c2ae828fe5ae4de75868845565403`, run [45658014573](https://github.com/integrated-recorder/core/actions/runs/45658014573) | Fast Go checks, Fast Go race, Frontend checks, Production process E2E 모두 통과 | 독립 운영 노드, 실제 네트워크·실기기·Docker acceptance 또는 보안 검토를 증명하지 않음 |
| Capacity 및 RC12 snapshot retry checkpoint | `a25713f439fc78883ed3344b095c581e60f52109`, GitHub run [45670731303](https://github.com/integrated-recorder/core/actions/runs/45670731303) | Fast Go checks/race, frontend checks, production-process E2E 모두 통과. 로컬 focused normal/race, vet, build, frontend typecheck/lint/test/build도 통과. 로컬 전체 Go short 실행은 이 macOS 실행 환경의 loopback/Unix socket 및 child-process 권한 제한으로 실패했으며, 전체 Go 결과는 Linux GitHub CI에서 확인 | Docker 배포, 독립 노드·운영 네트워크, 물리 기기 acceptance 또는 독립 보안 검토를 증명하지 않음 |
| Active replica integrity scrub/reallocation | `3a26385058072cf1b48c00222ac4ec57bb6d24ea`, GitHub run [45743419346](https://github.com/integrated-recorder/core/actions/runs/45743419346) | 전체 Go short/race short, vet/build 통과; scrub normal/race x10, lease transition race x50 통과; Fast Go checks/race, Frontend checks, Production process E2E 모두 통과 | same-process peer fixture만 검증. 반복 mismatch는 같은 inode의 안정 snapshot 증명이 아니며, 실제 독립 Provider 손상, WAN/NFS, quota/full-disk, two-node acceptance 및 물리 삭제 증거는 없음 |
| Tombstone delivery ACK crash/retry | `effe711`, macOS development host | `go test -short -count=1 ./...`, `go vet ./...`, `go build ./...`; Control Plane package normal/race; focused crash/reopen test race x10 모두 통과 | in-process peer boundary만 대체. 독립 노드 전송, WAN 분할, 물리적 파일 삭제 또는 전체 Race CI는 증명하지 않음 |
| Authority parser fuzz | `a876bc46`, macOS development host | `go test ./internal/authority -count=1`, `-race -count=1`; `FuzzParseSignedGrant` / `FuzzParseAuthorityEvent` 각각 `-fuzztime=2s` 통과 | 두 개의 짧은 local campaign만 증명. 장기 fuzzing, 독립 구현체 상호운용성, 독립 보안 검토는 미완료 |

M6 rekey HTTP fail-closed 경계 (`f8d0b2012f2dbf8bd1274693160382489bae3d6a`): 실제 sealed archive snapshot과 인증된 HTTPS/CSRF 요청을 이용해 클라이언트가 `recipient_public_key`를 주입하면 `archive_rekey_request_invalid`로 거부되고 rekey manager가 호출되지 않는지 확인했다. `go test ./internal/server -run '^TestArchiveReplicaRekeyRejectsCallerSuppliedRecipientPublicKey$' -count=1` 및 해당 race 테스트 통과. 긍정 경계는 `dcc8c7aa09675bddef09506ddf379a6467e37519`의 `TestArchiveReplicaRekeyResolvesFederatedRecipientAndAuditsSuccess`에서 두 Discovery mirror를 통한 현재 수신자 이력 조회, 인증 HTTPS/CSRF 성공 요청, manager로 전달한 federated identity 상태, envelope의 recipient key ID/public-key hash 결합, 성공 감사 이벤트를 확인했다. 이 route test의 manager는 capture double이며 실제 재암호화는 수행하지 않는다. focused normal, focused race, race `-count=20`, 전체 `go test -short -count=1 ./...`(권한이 허용된 macOS 실행), GitHub CI run `45855939717` 전체 4개 job 통과. 독립 노드의 transfer/rekey 수렴 acceptance는 미완료다.

M0 archive snapshot parser fuzz (`bb75220ada2c0df9d7c7af5775719eab73942b75`): canonical sealed snapshot seed에서 시작해 `archivesnapshot.Parse`가 받아들이는 모든 fuzz 입력이 `Marshal` 후 원래 바이트와 동일하게 왕복하는지 확인한다. malformed, duplicate-field 및 trailing-byte seed를 포함했다. `go test ./internal/archivesnapshot -count=1`, `go test -race ./internal/archivesnapshot -count=1`, 3초 fuzz campaign(75,141 executions, 신규 interesting input 24개) 통과. 이 검증은 parser panic/비정규 accept 경계를 다루며 전체 프로토콜 악의성, 긴 fuzz soak, 교차 구현체/독립 노드 검증은 증명하지 않는다.

M5 crypto envelope parser fuzz (`9ac41abe9564c6df8134200baff130b3d1cdac0a`): 공유 wire vector에서 유효한 key-envelope와 session-DEK envelope seed를 읽고, 두 public parser가 허용한 입력이 identity canonicalizer와 동일한 바이트로 marshal되는지 검증한다. malformed, duplicate-field, trailing-byte seed를 포함했다. 각 parser 2초 fuzz run 통과(각각 29,209 및 16,469 executions); cryptoarchive package normal/race 테스트도 통과했다. 이는 parser no-panic/canonicalization 일관성의 짧은 로컬 검증이며 envelope 서명·수신자 권한 정책, 긴 fuzz soak 또는 독립 구현체 acceptance를 증명하지 않는다.

M3 signaling wire parser fuzz (`3499ac82e118382e7135478d8a38928b5a9dd598`): signed `KindCancel` seed를 만들고 `signalingprotocol.ParseCanonicalMessage`가 허용하는 모든 입력이 `CanonicalMessage`에서 동일한 canonical bytes로 왕복하는지 검사한다. malformed, duplicate-field, trailing-byte 및 추가 JSON value seed를 포함했다. 2초 fuzz campaign(83,760 executions), package normal/race 테스트 통과. 이 검증은 parser shape/canonicalization만 다루며 현재 Identity/Node 권한, replay consumption, TLS signaling 또는 실제 네트워크를 검증하지 않는다.

현재 코드 트리 `20ec4507a720a7dbd0a710582631e22718c560fa`의 재실행 fuzz campaign(macOS, 임시 GOCACHE): Authority signed grant/event 각각 5초(65,630 / 63,306 executions), Snapshot canonical round-trip 20초(484,653), KeyEnvelope 15초·4 workers(377,360), Session-DEK envelope 15초(395,399), signaling message 15초(277,983). 모두 통과했고 crash나 failing corpus는 없었다. KeyEnvelope는 single worker 실행에서 진행률이 낮아 4 workers로 재실행했고 처리량이 증가했다. 이는 제한된 로컬 parser fuzz campaign이지 장기 soak, 독립 구현체 상호운용성 또는 보안 검토를 증명하지 않는다. 기본 사용자 Go cache 경로는 sandbox 권한 오류로 사용할 수 없어 임시 캐시로 재실행했다.

현재 v0.2 개발 코드 SHA `20ec4507a720a7dbd0a710582631e22718c560fa`에서 별도 프로세스 acceptance `go test -count=1 ./internal/peertransport -run '^TestPeerTransportSeparateProcessAcceptance$'` 및 race x10 통과(47.876s). 두 OS 프로세스, 별도 durable Node Key store, 별도 TLS Discovery directory, 재시작 후 Pion DataChannel 상호 인증·데이터 전달을 확인한다. 같은 SHA에서 capability-checked Pion snapshot API `go test -race -count=10 ./internal/peerapi -run '^TestAuthenticatedPionSessionServesCapabilityCheckedSnapshot$'`(41.936s), 그리고 실제 server HTTP→peer API encrypted inbox import 및 HTTPS/CSRF→Runtime IPC→Recorder Engine rekey durability `go test -race -count=10 ./internal/server -run '^(TestReplicaInboxHTTPImportsCrossIdentityCiphertextThroughPeerAPI|TestArchiveReplicaRekeyHTTPRouteThroughEngineIPCAndDurableStore)$'`(219.062s) 통과. 최신 후보 CI run [45873695179](https://github.com/integrated-recorder/core/actions/runs/45873695179)의 Go, race, frontend, production-process E2E 네 job도 성공했다. 이 증거는 같은 호스트/테스트 Discovery 및 authority fixture의 검증이며 서로 다른 운영자·네트워크, 외부 NAT/TURN, 실제 외부 Discovery 운영, 물리 기기 또는 Docker migration을 입증하지 않는다.

동일 v0.2 소스 SHA `20ec4507a720a7dbd0a710582631e22718c560fa`의 Playwright production browser E2E `npm run test:e2e`는 23/23 통과(2.6m), `npm run test:e2e:peer-mobile` WebKit 암호화 playback/seek는 1/1, `npm run test:e2e:identity` Chromium virtual-authenticator identity/Node/recovery는 1/1 통과했다. 테스트 서버와 browser fixture는 로컬이다. 결과는 현재 UI/API 수직 경로를 검증하지만 외부 peer 네트워크, 물리 iPhone Safari, 실제 passkey authenticator 또는 independent-node acceptance를 입증하지 않는다.

RC12→현재 후보 native process upgrade (`darwin/arm64`, 동일 임시 DATA_DIR): 로컬 exact tag `v0.1.0-rc.12` / commit `d4a14d4fab908a0cb415dacd47e7f0d9bc63be8d` Runtime Host와 current source `20ec4507a720a7dbd0a710582631e22718c560fa` candidate Host 및 image-bundled roles를 각각 빌드해 순차 실행했다. RC12 Host health 200 뒤 API로 임시 Owner를 만들고 정상 종료했다. 같은 데이터로 candidate를 실행하자 health 200, 기존 계정 로그인, setup state 보존 및 candidate generation 활성화를 확인했다. RC12 generation은 previous/draining으로 남았고 AdapterSetID, StorageProviderSetID, StorageInstanceID가 유지됐다. candidate를 migration source 환경값 없이 재시작한 뒤에도 health/로그인, active generation ID/count와 pin이 동일했으며 양 Host는 종료 코드 0으로 정상 종료했다. **범위 제한:** 이는 같은 Mac의 native process upgrade와 사용자 계정 보존을 검증한다. 실제 녹화 media/archive, Linux/Docker, UID/GID bind mount, NFS, 독립 노드/네트워크 또는 installer rollback은 검증하지 않는다.

**Release eligibility는 NO-GO다.** 독립 운영 노드/Discovery, 외부 NAT/TURN, 실제 Docker upgrade, 물리 iPhone Safari 및 독립 보안 검토 같은 필수 acceptance 게이트가 남아 있다. Docker와 실기기 검증은 이 개발 세션에서 실행하지 않는다.

M7 tombstone delivery crash/restart (`effe711`): `TestReplicaTombstoneDeliveryRetriesAfterAckPersistenceFailure`는 Provider가 tombstone과 signed report를 저장한 뒤 source의 첫 `MarkTombstoneDelivered` durable write를 fault-inject해 실패시킨다. Source lease store를 다시 열고 reconciler를 재실행해 byte-identical signed tombstone 재전송, Provider의 단일 tombstone 유지, source delivery ACK 수렴을 확인한다. 실제 DurableAuthority와 Node-signed offer/tombstone을 사용한다. focused normal 및 race x10, Control Plane 전체 normal/race, 전체 Go short, vet/build 통과. 전체 Go short에서 최초 sandbox 실행은 loopback/Unix socket 권한 제한으로 실패했으며 허용된 재실행은 통과했다. 이 시험은 peer transport, WAN 분할, 물리 파일 삭제를 검증하지 않으며 signed report는 삭제의 관측 증거일 뿐 물리적 완전 삭제 증명이 아니다.

M0 Authority parser fuzz (`a876bc46`): `ParseSignedGrant` 및 `ParseAuthorityEvent`에 공유 authority protocol vector의 유효 서명 wire를 seed로 추가했다. 빈/잘못된 JSON, 중복 signature, 알 수 없는 필드, 추가 JSON, 잘못된 base64url, 정확한 최대 길이(파서가 수용하는 경우)와 최대 길이 초과 입력을 포함한다. 파서가 입력을 수용하면 재직렬화된 wire와 입력의 canonical JSON이 동일해야 한다. 각 parser의 2초 fuzz smoke, authority package normal/race 통과. 이 검증은 짧은 로컬 campaign만 증명하며 장기 fuzz, 독립 구현체, 악의적 네트워크 및 독립 보안 검토를 증명하지 않는다.

M7 offer/transfer 제품 wiring (`20ec4507a720a7dbd0a710582631e22718c560fa`, macOS): `cmd/control-plane/main.go`가 background loop에 bounded owner-authorized Offer reconciler와 accepted-Lease transfer reconciler를 연결한다. Offer 생성/idempotency와 명시 수락 Lease만 transfer되는 경계에 대해 `go test ./cmd/control-plane -run '^(TestReplicaOfferReconcilerCreatesBoundedOwnerAuthorizedOffersAndIsIdempotent|TestReplicaTransferReconcilerResumesOnlyExplicitlyAcceptedLiveLeases)$' -count=1` 및 동일 대상 `go test -race ... -count=1`이 통과했다. 이 시험은 local stores/peer fixtures이며 독립 노드에서의 consent, transfer, 최신성 수렴을 입증하지 않는다.

M0 parser fuzz 재검증 (`20ec4507a720a7dbd0a710582631e22718c560fa`, macOS): Authority signed grant/event 각각 5초(65,630 / 63,306 executions), Snapshot canonical round-trip 20초(484,653), KeyEnvelope 15초·4 workers(377,360), Session-DEK envelope 15초(395,399), signaling message 15초(277,983) 통과. crash와 failing corpus 없음. KeyEnvelope는 1 worker일 때 실행 수가 5–6에 정체되어 4 workers로 다시 돌렸고 정상적으로 처리량이 증가했다. 이들은 제한된 로컬 fuzz campaign이지 장기 soak나 독립 구현체 보안 검토는 아니다. 기본 Go cache의 sandbox 권한 오류를 피해 `/private/tmp/ir-v020-fuzzcache`를 사용했다.

Identity/Discovery 장애와 로컬 녹화 독립성 (`20ec4507a720a7dbd0a710582631e22718c560fa`, macOS): `internal/server/server_test.go:175`의 `TestLocalRecordingCommitsCanonicalMediaDuringDiscoveryOutage`는 실제 `/api/recordings` 요청, adapter host, HLS acquisition 및 canonical storage를 사용한다. 두 Discovery mirror로의 history 게시 실패를 먼저 확인하고도 fixture segment가 요청·커밋되며 저장 payload가 원본 bytes와 동일한지 검사한다. 제가 `go test ./internal/server -run '^TestLocalRecordingCommitsCanonicalMediaDuringDiscoveryOutage$' -count=1` 및 동일 대상 race 명령을 재실행해 통과했다. 이 시험은 이미 실행 중인 server의 recording 경로를 검증하며 전체 Control Plane startup, 독립 Discovery 서비스, 실제 외부 source를 입증하지 않는다.

M2 concurrent fork resolution (`20ec4507a720a7dbd0a710582631e22718c560fa`, macOS): `go test -race ./internal/globalidentity -run '^(TestConcurrentRegistryForkImportsFreezeWithoutChoosingWinner|TestRecoveryRootForkResolutionSelectsExplicitBranchAndPersists|TestRecoveryRootResolutionPreservesAndOrphansNestedForkEvidence)$' -count=20` 통과(173.986s). 유효한 동시 fork import에서 임의 winner가 선택되지 않는지, root가 명시한 branch 선택과 중첩 fork evidence 보존이 반복 race 실행에서 유지되는지 검사한다. 이는 동일 호스트의 local store 동시성 시험이며 독립 운영 노드 간 최신성·fork 수렴 acceptance를 대체하지 않는다.

최신 로컬 검증 체크포인트 `cca69cfba97b26ff678a5a361526393dc3e71b93` (macOS, 개발 브랜치): Global Identity fork 처리에서 idempotent 재시도는 활성 권한 이력에 실제로 적용된 event만 성공으로 보고한다. rejected fork evidence에만 있는 node event는 거부하고, 상충하는 recovery-root `fork_resolve` 이력 동기화는 `ErrIdentityFork`로 동결하며 두 서명 branch tail을 재시작 뒤에도 보존한다. 명시되지 않은 두 번째 root-resolution 충돌 해결 절차는 추가하지 않았고, 이 상태는 fail-closed이지만 복구 usability가 남은 설계 공백이다. 회귀시험은 selected/evidence-only node 및 resolution retry, same-head competing resolutions, opposite-head resolutions, restart 후 evidence를 검증한다. 전체 Go short 및 race suite, `go vet ./...`, `go build ./...` 통과; frontend Vitest 60 files / 292 tests, typecheck, lint, production build 통과; identity Chromium E2E 1/1; installer 49 tests 통과(1 skipped). 신규 same-host multi-process Peer API 시험은 별도 프로세스 Node Key store 2개, HTTPS Discovery store 2개, authenticated Pion session, 실제 scoped snapshot API, uncommitted grant 거부를 확인했으며 normal/race 모두 통과한다. `TestLocalRecordingCommitsCanonicalMediaDuringDiscoveryOutage`는 현재 SHA에서 normal/race 통과한다. 전체 Go suite의 첫 sandbox 제한 실행은 loopback/Unix socket 및 child executable 권한 거부로 실패했고, 동일 suite를 해당 로컬 권한으로 재실행해 통과했다. Docker, 서로 다른 운영 노드/네트워크, 외부 NAT/TURN, 물리 기기, 실제 RC12 사용자 설치 migration 및 독립 보안 검토는 이 SHA에서 수행하지 않았다. GitHub CI도 이 로컬 SHA에서 실행되지 않았다.

이 checkpoint는 M0–M9 전체 완료를 의미하지 않는다. **Release eligibility: NO-GO.** 특히 실제 independent-node/network/TURN/physical-device/Docker migration acceptance, independent security review, 키 회전·폐기 정책 결정, fork resolution 충돌의 사용자 복구 절차가 남아 있다.

현재 로컬 후보 `7586061d4f296364d1a9245e377277214d543e35` (2026-11-27, macOS 개발 환경): 코드 변경 기준 `cca69cfba97b26ff678a5a361526393dc3e71b93`에서 추가 소스 변경은 없고, 그 뒤의 두 커밋은 문서 증거 갱신이다. Linux/amd64 cross-build `GOOS=linux GOARCH=amd64 go build ./...` 성공, `node --test protocol/*/vector.test.mjs` 9/9 통과, `git diff --check` 통과를 확인했다. Go 명령은 기본 module download stat-cache 위치에 대한 권한 경고를 출력했지만 빌드는 exit 0이었다. 이 후보 SHA에 대한 원격 GitHub CI는 실행되지 않았다. 최신 fork 검토에서 서로 다른 recovery-root 서명 `fork_resolve` 충돌은 기존 코드가 fail-closed로 동결하고 양측 증거를 보존하지만, 두 결정의 해시를 결속해 다시 해결하는 2단계 프로토콜은 명세되어 있지 않음을 확인했다. 명세를 임의로 확장하지 않아 이 상태는 의도적으로 unresolved 설계/복구 gate다. Release eligibility는 계속 **NO-GO**다.

`6e90ff26c43a4083d2bf0924f94bb9f25c76cdd5` 코드 후보에서 `npm run test:e2e:identity`를 로컬 Chromium으로 재실행해 Global Identity 생성·복구, virtual passkey 및 Node 등록/폐기 E2E 1/1 통과했다. 첫 sandbox 실행은 loopback bind 권한으로 시작 전 실패했고, 같은 테스트를 명시적으로 허용된 로컬 loopback 실행에서 통과시켰다. E2E harness의 원격 아카이브 재생 시나리오는 같은 Global Identity의 peer만 다루므로 교차 신원·Discovery 권한을 포함한 브라우저 재생 검증으로 간주하지 않는다. 테스트용 UI build 결과는 tracked generated assets 복구 및 새 untracked build asset 제거 후 작업 트리에서 제외했다.

동일 코드 상태(`e9967354a56c3a4ea1b65d3276bd050d426b66aa`, 문서 전용 변경 포함)의 `npm run test:e2e` production-process Chromium suite는 local loopback을 허용한 실행에서 23/23 통과(2.7분)했다. 실제 Go backend를 이용한 credential/bootstrap, HLS 녹화 및 VOD 재생/seek, metadata, storage setting, preview, workflow adapter, 계정/RBAC, HTTPS 전환, timed event 및 Watch 경로를 포함한다. HTTPS 시험의 self-signed certificate handshake 경고는 예상된 테스트 인증서 신뢰 경고였고 해당 시나리오는 통과했다. 이 suite의 remote-playback fixture는 별도 독립 운영 Discovery 및 cross-identity network path가 아니며, independent-node acceptance를 대체하지 않는다. 빌드로 생성된 UI asset은 suite 종료 후 기준 Git 상태로 복구했다.

Legacy witness transition follow-up (uncommitted local tree based on `a9c0fd22995a8fc1a904b8264a4ab4fc5fc6721d7`, macOS): recovery-root signature now binds subject kind/ID, exact sequence/head, canonical history digest, and issue time. The identity UI signs the exported public history in browser memory and downloads it with the transition; it does not send recovery material to the server. Existing OwnerSubject histories are exported only when controlled by the local Global Identity, with signature-wire conversion and the protocol's fixed schema-version digest projection. Each witness operator must use the local-only `identity-witness approve-transition --transition-file ...` command, review and type the exact tuple, and hold the witness host's local key; no HTTP approval route exists. Approval records are private, durable, pending/committed, bound to exact transition and effective UID, and exact replay is idempotent. The documented limit is explicit: recovery-key control plus operator review anchors the chosen available head but cannot prove no later unwitnessed event existed before enrollment. Focused normal/race Go tests, CLI tests, frontend 20/20 focused tests, typecheck, lint, and diff check passed in the current worktree. This is local verification only: independent witness operators, separate hosts/networks, configured quorum, and RC12 production migration remain unverified; M2/M6 and release eligibility remain PARTIAL/NO-GO.

2026-11-27 M9 RC12→v0.2 candidate Docker acceptance (GitHub Actions workflow run `45890478607`, Ubuntu 24.04 Linux Docker amd64, candidate SHA `227e941be1fed53a2664280f5e54389102343666`): 격리된 CI fixture에서 게시된 RC12 baseline 설치, 해당 SHA의 candidate로 upgrade, Owner session·canonical archive fixture·provider pins 보존, 동일 candidate 재시도 및 container recreation 후 idempotency를 확인했다. 이 증거는 해당 CI fixture의 Docker 경로에만 한정된다. 독립 네트워크, 실제 사용자의 RC12 설치 migration, 물리 장치, 외부 TURN 또는 release completion을 입증하지 않는다.

2026-11-27 교차 신원 원격 재생 수직 통합 (로컬 미커밋 작업 트리, HEAD `a9c0fd22995a8fc1a904b8264aab4fc5fc6721d7`, macOS, Chrome): `npm run test:e2e:cross-identity` 1/1 통과. 두 별도 Core 프로세스와 durable Identity/Node Key, 두 Discovery TLS listener, 실제 Pion signaling/authenticated peer API, signed `archive.view` capability, 실제 제품 archive browser, Passkey session key 및 session-DEK envelope를 거쳐 4개 암호화 객체를 브라우저에서 복호화하고 HLS 재생/seek했다. capability 폐기 뒤 조회 거부도 확인했다. 이 시험 전 발견한 response kind 12 framing 상한 오류와 세션 간 응답 reader 직렬화 누락을 수정하고 각각 회귀 테스트를 추가했다. 정상 Discovery identity-history GET의 동일 NAT 대역 예산 초과도 재현되어 해당 read endpoint에 요청 수와 응답 바이트의 독립 제한을 추가했으며 handler-level 1200-request 경계 테스트를 race 아래 통과했다. 실제 변경 트리에서 `go test -short -count=1 ./...`, `go test -race -short -count=1 ./...`, `go vet ./...`, `go build ./...`, focused `-race -count=50` 및 Chrome 교차 신원 E2E 통과; Vitest 60 files / 292 tests, typecheck, lint, build 통과. E2E는 동일 Mac의 두 프로세스와 fixture Discovery endpoints이므로 독립 노드/네트워크, external TURN, Docker, physical iPhone Safari, GitHub CI 또는 production migration을 입증하지 않는다. 이 로컬 delta는 미커밋이며 `a9c0fd2`의 기존 원격 CI 결과에 포함되지 않는다.

2026-11-27 독립 신원 freshness witness 설계 승인 및 제품 경로 부분 통합 (미커밋 작업 트리, base HEAD `a9c0fd22995a8fc1a904b8264aab4fc5fc6721d7`): 사용자가 Discovery와 별도로 운영되는 witness 신뢰 모델을 선택했다. `docs/v0.2.0/PROTOCOL_WITNESS_V1.ko.md`는 Identity 및 OwnerSubject checkpoint, pinned 2-of-3 기본 quorum, nonce-bound receipt, 단조 증가 및 기존 Identity enrollment 경계를 정의한다. `internal/identitywitness`는 strict HTTPS 조회, out-of-band key pinning, nonce-bound signature/quorum 검증과 strict config parsing을 제공한다. Global Identity 및 OwnerSubject 원격 authority resolver와 peer/replica/tombstone production wiring은 witness client 없이는 fail-closed하도록 연결했다. 전체 `go test -short -count=1 ./...` 통과, `go test -race -count=1 ./internal/identitywitness ./internal/authority ./internal/lease`, 선택된 Runtime Host server race regression, `go vet ./internal/identitywitness`, `git diff --check` 통과. Playwright 관리 Chromium 실행 파일은 없지만 설치된 시스템 Chrome으로 교차 신원 암호화 재생 E2E 1/1 통과했다. 그 뒤 replica Offer→Inbox→Import를 3-process UI 시험에 확장해 C의 독립 Node 생성, B의 서명 위임 및 C의 history import까지 성공했으나, 복제 assertion 전에 A↔B Pion signaling handshake가 실패했다. 앞선 2-process playback 실행은 통과했지만 원인은 아직 분리되지 않았다. durable witness service와 HTTPS 전용 `cmd/identity-witness` daemon이 추가되어 genesis-only 등록·history 전진·fork freeze·재시작 checkpoint 재도출, 오프라인 서명키 생성 및 strict TLS key handling을 제공한다. Global Identity/OwnerSubject mutation의 Discovery+witness quorum publication 연결도 추가됐다. 다만 실제 독립 운영자 witness 세 곳, out-of-band trust 운영, RC12 trust transition 및 witness quorum acceptance는 검증하지 않았다. 따라서 최신성 위험은 현재 설정에서 운영 검증되지 않았고 M2/M6 freshness는 **PARTIAL / NOT ACCEPTANCE VERIFIED**다.

2026-11-27 witness 추가 검증: 서비스 시작 시 Ed25519 private key의 seed와 저장 공개키 부분이 일치하는지 검증하고, 불일치하면 durable state 생성 전에 거부한다. 회귀 테스트로 위 fail-closed 조건을 확인했다. Client는 pinned HTTPS witness 하나라도 history conflict(HTTP 409)를 보고하면, 나머지 두 응답이 일치해도 stale quorum을 거부한다. 응답 본문은 읽거나 로그에 기록하지 않는다. `go test -race -count=1 ./internal/identitywitness ./internal/witnessservice ./internal/authority ./internal/lease` 통과. 전체 `go test -race -short -count=1 ./...`는 실행 권한이 있는 macOS 환경에서 통과했다. 제한된 실행에서는 loopback/Unix socket/child-process 권한이 차단되어 실패했으며, 허용된 재실행 결과를 기준으로 삼았다. 웹 typecheck/lint 통과, 전체 Vitest는 단독 재실행에서 60 files / 292 tests 통과(병렬 실행 중 발생한 2개 timeout은 단독 재실행 성공). 확장된 3-process Offer→Inbox→Import UI 시험에서 B의 Identity 생성, C의 Node 위임·history import와 peer-session 요청은 성공했지만 B↔C signaling handshake가 120초 뒤 504 `peer_connection_timeout`으로 끝났다. C의 initiator는 `await_accept` timeout, 두 accept loop는 `await_init` timeout을 기록했으며 Offer→Inbox→Import는 도달하지 못했다. 동일 작업 트리의 별도 2-process A↔B Chrome cross-identity playback 재실행은 1/1 통과했다. B↔C harness 또는 same-identity auto-connect/session 경로의 원인은 미분리 상태다. 최신 변경 후 전체 race/build/front-end 검증도 다시 수행해야 한다. 독립 witness quorum acceptance, RC12 trust transition, 외부 Discovery/TURN/노드 검증은 미완료이므로 M2/M6/M7은 **PARTIAL**, Release eligibility는 **NO-GO**다.
2026-11-29 현재 미커밋 트리 재검증 (base HEAD `a9c0fd22995a8fc1a904b8264aab4fc5fc6721d7`, macOS/arm64): 복구 키 서명 + 각 설치 witness의 명시적 로컬 운영자 승인으로 RC12 기존 Identity/OwnerSubject anchor를 등록하는 절차를 추가했다. 승인 문서는 정확한 subject/sequence/head/history digest에 결속되고, witness마다 같은 문서를 승인해야 한다. recovery private key는 브라우저 밖으로 나가지 않으며 witness HTTP 승인 API도 없다. 오래된 전환 문서는 승인하지 말아야 하고, 사전 witness 시기의 누락된 후속 이력이 없었다는 사실은 소급 증명되지 않는다. 한 개 로컬 witness store의 멱등성·fork/fail-closed 회귀시험은 통과했지만 동일 문서를 이용한 독립 운영자 quorum 의식은 미검증이다.

같은 미커밋 후보에서 `go test -short -count=1 ./...`, `go test -race -short -count=1 ./...`, `go vet ./...`, `go build ./...`, `git diff --check` 통과. 웹 전체 Vitest 60 files / 294 tests, typecheck, lint, build도 통과했다. 최신 session UI query 갱신 변경은 focused Vitest 2 files / 20 tests와 real Go backend Chromium identity E2E 1/1로 검증했다. 그 E2E에서 드러난 typed-nil manager 및 분산 authority용 Discovery 미구성은 E2E backend fixture에만 수정했고, fixture normal/race compile 및 vet 통과. Cross-identity encrypted playback/revocation 1/1 및 3-process replica Offer→Inbox→explicit Import lifecycle 1/1도 설치된 Chrome으로 통과했다. 모든 브라우저·Discovery·witness 시험은 동일 macOS host의 임시 process와 test witness를 사용했다.

이 결과는 로컬 수직 통합 증거일 뿐 독립 운영 노드·독립 witness 운영자·서로 다른 네트워크·외부 NAT/TURN·물리 iPhone Safari·실제 RC12 사용자 데이터 migration·Docker 배포·독립 보안 검토를 대체하지 않는다. 최종 dirty tree에는 원격 CI가 없으므로 v0.2.0 Release eligibility는 **NO-GO**다.

2026-11-29 fork-resolution policy follow-up (uncommitted local tree, base HEAD `a9c0fd22995a8fc1a904b8264aab4fc5fc6721d7`): 사용자가 승인한 2단계 복구 서명 절차를 구현했다. 서로 다른 branch를 선택한 유효 recovery-root `fork_resolve` 둘이 충돌하면 identity는 계속 frozen이며 선택 순서나 시간으로 승자를 정하지 않는다. 새 `fork_resolution_resolve`는 원래 decision fork, 충돌 evidence fork, 두 정확한 resolution event hash, 두 branch head와 선택을 모두 서명 payload에 결속하고 선택 branch 끝에 append한다. 양쪽 resolution/evidence는 export, import, restart 후에도 보존된다. 잘못된 signer, 누락·추가·변조된 field, 다른 identity/fork로의 재사용은 거부한다. `go test -short -count=1 ./...` 및 `go test -race -short -count=1 ./...` 전체 통과. 추가로 fork conflict test race `-count=20`, `go vet ./...`, `go build ./...`, `git diff --check` 통과. Frontend Vitest 60 files / 295 tests, typecheck, lint, production build 통과. Conflict-resolution UI component test는 13개 통과했으며 빈 root parent가 JSON/API payload와 signed event에 보존되는 것을 확인했다. Multi-process Chromium replica lifecycle E2E는 signed Offer→inbox→explicit import까지 1/1 통과. 최초 sandbox 서버 테스트는 제한된 socket/process 권한과 child process 실행으로 실패했으나 권한 허용 재실행에서 전체 Go short/race suite가 통과했다. 독립 노드 수렴, 실제 witness operator 절차, Docker, 외부 네트워크/TURN, 실기기, production RC12 migration, 독립 보안 리뷰 및 최종 SHA CI는 미검증이다. Release eligibility는 **NO-GO**다.

2026-11-29 계속 작업한 dirty tree 검증 (기준 HEAD `a9c0fd22995a8fc1a904b8264a4ab4fc5fc6721d7`, macOS/arm64): Witness가 `ForkCount`를 unresolved 상태로 잘못 취급해 복구 키로 명시 해결된 Global Identity 이력도 checkpoint하지 못하던 경계를 수정했다. Witness는 비-frozen 상태만으로 통과시키지 않고 `HistoryRegistry.Import`에서 recovery-root resolution 서명과 전체 retained evidence를 다시 검증하며, 해결 이력의 정확한 head만 checkpoint한다. 잘못된 서명자·손상 서명·미해결 이력은 거부되고, restart 후 checkpoint가 유지된다. Legacy Global Identity 승인 CLI도 resolved non-frozen history를 허용하되 signed tuple/digest/head 확인을 유지한다. OwnerSubject fork는 publication/checkpoint 모두 계속 fail-closed다. 새 RC12 sharded archive 회귀시험은 canonical timeline, init map, discontinuity, media sequence/duration, restored payload digest와 source archive 비변경을 snapshot→암호화→restore→VOD playlist 경로에서 검사한다. Passkey 인증 성공 후 별도 Global Identity session query/cache/UI가 stale 상태로 남는 문제를 고쳐 인증 결과를 다시 조회하고 cache에 반영한다. `GOCACHE=/tmp/ir-v02-go-cache go test -short -count=1 ./...`, `go test -race -short -count=1 ./...`, `go vet ./...`, 권한 허용 재실행의 `go build ./...`, `git diff --check` 통과. Frontend `npm test -- --run` 60 files / 296 tests, typecheck, lint, production build 통과. Identity component의 passkey sign-in UI regression 14/14 통과. 수동으로 warmed Go cache에서 현 dirty frontend를 embed한 실제 Go backend를 빌드하고 Playwright `global-identity.spec.ts`를 Chromium으로 실행해 독립 Node 등록·폐기 및 Passkey 복구 시나리오 1/1 통과했다. 프로젝트 identity runner 자체는 cold isolated Go build/cache copy로 webServer 180초 timeout이 발생해 suite에 도달하지 못했으므로 runner 경로는 별도 개선 대상이며, 수동 E2E 결과는 그 runner 경로 검증을 의미하지 않는다. Docker·독립 운영 노드/네트워크/witness·물리 기기·실제 RC12 설치 migration·외부 보안 검토·최종 후보 CI는 미검증; release eligibility는 **NO-GO**다.

2026-11-29 E2E 실행기 재검증: `web/e2e/run-backend.mjs`에서 불필요한 전체 Go module-cache 복사와 매 실행별 빈 build cache를 제거했다. 실행 바이너리와 `DATA_DIR`는 계속 임시 격리하며 Go의 content-addressed cache만 재사용한다. cache 환경 상속 회귀 검사는 7/7, 표준 `npm run test:e2e:identity` Chromium real-backend 시나리오는 1/1 통과(빌드 후 테스트 16.1초, 전체 실행 약 29초)했다. 해당 명령은 최신 프런트엔드를 embed하여 실행했다. 마지막 전체 프런트엔드 검증은 Vitest 60 files / 296 tests, typecheck, lint, build 모두 통과. 이는 same-host virtual authenticator 시나리오이며 physical passkey와 독립 장비 수용을 입증하지 않는다.

2026-11-29 동일 현재 dirty tree 추가 브라우저 acceptance: `IR_E2E_BROWSER_CHANNEL=chrome npm run test:e2e:cross-identity` 1/1 통과. 두 실제 Core test process와 TLS Discovery fixture가 별도 identity/node key/capability로 Pion 연결했고, 브라우저가 암호화 snapshot VOD를 복호화·재생한 뒤 권한 폐기 거부를 확인했다. `IR_E2E_BROWSER_CHANNEL=chrome npm run test:e2e -- --config=playwright.replica-lifecycle.config.ts` 1/1 통과: 3 Core process, signed Offer, provider의 명시적 Inbox import, ciphertext transfer/readback 후 durable active lease 확인. 두 시험의 test archive는 synthetic fixture, processes 및 discovery는 같은 Mac이다. 같은 코드 상태에서 resolved GlobalIdentity controller → OwnerSubject publication/checkpoint 정상, OwnerSubject fork fail-closed를 확인하는 witness 회귀 normal/race와 `go test ./cmd/identity-witness`도 통과했다. 이는 독립 운영 노드·WAN/TURN·외부 witness operators·Docker acceptance가 아니다.

2026-11-29 Runtime Host witness 설정 전달: `TestIdentityWitnessConfigurationReachesOnlyControlAndFailsClosedWhenUnsafe`는 설치 환경에서 설정한 bounded witness JSON이 최초 Control 설정에 전달되고 Recorder Engine에는 전달되지 않으며, 미설정·과대 크기·NUL 입력을 안전하게 다루는 경계를 검사한다. `TestAdapterReconcileActivatesPinnedSetAndRollbackRestoresTuple`은 후보 Control 시작과 rollback/restart에도 동일 설정이 적용됨을 검사한다. 현재 dirty tree에서 저장소 전체 `GOCACHE=/tmp/ir-v02-go-cache go test -short -count=1 ./...` 및 `go test -race -short -count=1 ./...` 통과(2026-11-29; race server 277.681s), `go vet ./...`, `go build ./...`, `git diff --check` 통과. 제한 실행에서 로컬 IPv6 bind 및 child executable 권한이 거부됐으나 권한 허용 재실행에서 통과했다. 이 검증은 같은 호스트의 자식 프로세스 설정 wiring만 입증하고 독립 witness 운영자/쿼럼, 실제 배포 비밀 관리, 외부 네트워크 최신성은 입증하지 않는다.

같은 날 2단계 fork recovery HTTP 경로: `TestGlobalIdentityForkResolutionRouteAppliesSecondStageRootChoice`가 상반된 두 recovery-root 결정을 생성한 뒤 인증·CSRF 적용 endpoint에 두 decision event hash를 결속한 두 번째 서명 결정을 전송하고, frozen 상태 해제·fork 증거 보존·감사 로그 기록을 검사한다. 해당 서버 테스트 normal 및 race 각각 1회 통과했다. 이는 route/store 통합 회귀이며 독립 복구 주체의 운영 절차나 다중 노드 이력 수렴을 입증하지 않는다.

2단계 resolution 반복 race (`2026-11-29`, macOS): `GOCACHE=/tmp/ir-v02-go-cache go test -race -count=20 ./internal/globalidentity -run '^TestRecoveryRootResolvesConflictingForkDecisionsAndRetainsEvidence$'` 통과(100.792s). 20회마다 두 반대 root decision을 만들고 서명된 선택, evidence export/import, restart persistence를 확인했다. 동시 다중 장비 복구나 network partition은 검증하지 않는다.

M2/M3/M6/M8 교차 신원 제품 E2E (`2026-11-29`, macOS): Cross-identity Chromium E2E의 always-accept Witness stub을 제거하고, 고유 Ed25519 key와 durable store를 가진 세 HTTPS `witnessservice` 인스턴스 + 실제 `identitywitness.Client`의 2-of-3 quorum으로 교체했다. 두 실제 Core 프로세스가 각기 다른 Node/Global Identity로 Discovery history 게시·최신성 검증·Pion 접속을 수행하고, capability 권한으로 브라우저 암호화 VOD 재생과 폐기 후 거부를 확인했다. `IR_E2E_BROWSER_CHANNEL=chrome npm run test:e2e:cross-identity` 통과 1/1 (43.1s; deterministic initiator metadata 및 identity-bound session guard 추가 전 실행). 추가로 simultaneous crossed-dial에서 양쪽 SessionManager가 같은 서명된 initiator를 기준으로 동일한 Pion 세션을 선택하도록 수정하고, 서명된 initiator가 local/remote Node 중 하나인지, 기존 세션과 동일 Global Identity인지 확인해 fail-closed한다. preferred session 도착 순서 두 경우와 잘못된 initiator·identity 교체 거부의 focused normal/race test, 양 끝이 같은 initiator를 관측하는 TURN relay signaling normal/race test 통과. 저장소 전체 Go short normal/race suite는 crossed-dial 핵심 변경 기준으로 통과했으며, 후속 identity-bound guard는 focused normal/race 및 `go vet ./...`, `go build ./...` 통과. E2E는 실제 HTTP Witness/Discovery 서비스와 실제 Core child process지만 한 Mac의 loopback, synthetic archive, test TLS CA 및 test key다. 독립 운영자, 실제 서로 다른 network/NAT, production Witness quorum와 외부 TURN은 검증하지 않는다.

복제 lifecycle E2E 재검증 (`2026-11-29`, macOS): 앞선 실패 `replica.checkpoint`/`request_invalid`는 제품 결함이 아니라 E2E 전용 KeyResolver가 서명 시각에 현재 witness freshness를 다시 요구한 테스트 구현 차이였다. 제품은 서명 시점의 검증된 historical identity key로 기존 서명을 확인하고 current authorization/freshness를 별도로 검사한다. 이 차이 때문에 유효한 durable offer가 E2E에서 거부됐다. `internal/lease.HistoryKeyResolver`로 역사 시점 키 검증을 공유하고 Control Plane과 브라우저 E2E가 같은 코드를 사용하게 했다. 현재 dirty tree HEAD `a9c0fd22995a8fc1a904b8264a4ab4fc5fc6721d7`에서 `go test -count=1 ./internal/lease ./cmd/control-plane`, `go test -race -count=1 ./internal/lease ./cmd/control-plane`, focused peerapi race test 및 `IR_E2E_BROWSER_CHANNEL=chrome IR_E2E_DATA_DIR=<isolated-temp> IR_E2E_REPLICA_LIFECYCLE=1 ./node_modules/.bin/playwright test --config=playwright.replica-lifecycle.config.ts` 통과(1/1). 브라우저는 실제 Go backend 두 프로세스를 통해 signed Offer, 수신 inbox, 명시적 import, encrypted checkpoint/readback, active lease 완료까지 검사했다. 이는 synthetic archive와 단일 개발 호스트의 process integration이며 독립 운영 노드, Docker, WAN/NAT/TURN, 실제 사용자 콘텐츠 또는 production migration acceptance를 입증하지 않는다.


M7 Offer reconciler 취소/재시도 경계 (`2026-11-29`, 동일 dirty worktree): provider 하나의 Offer가 durable하게 기록된 직후 context가 취소되면 기존 코드는 이를 성공으로 반환해 batch 일부 완료와 취소를 혼동했다. Reconcile은 다음 provider 전에 취소를 반환하고 batch 끝에서도 취소를 검사한다. 회귀시험은 첫 Offer를 보존하면서 `context.Canceled` 반환, 같은 시점 재실행 시 두 번째 위임 provider만 발급, 최종 반복에서 중복 없음까지 확인한다. Focused offer/planner normal, 회귀 race, Control Plane 전체 normal/race 및 전체 Go short/race suite가 통과했다. 이 시험은 deterministic lease/peer fixture이며 실제 노드 장애·network partition은 검증하지 않는다.

2026-11-29 M4 replica snapshot-chain agreement: remote archive browser가 연결된 복제본의 head 또는 과거 snapshot을 비교할 때 content identity와 sequence 외에 `previous_snapshot_id`도 비교한다. Sequence/predecessor는 content hash에 포함되지 않으므로 predecessor 불일치를 무시하면 동일 content snapshot이 서로 다른 history branch를 나타낼 수 있다. Head auto-selection과 과거 탐색 각각에 동일 snapshot ID/content/sequence 및 상이한 predecessor를 가진 회귀 사례를 추가했다. 변경된 트리에서 `npm test -- --run` (60 files / 302 tests), `npm run typecheck`, `npm run lint`, `git diff --check` 통과. 이는 UI가 연결된 replica disagreement를 fail-closed하는 same-host browser test이며 독립 노드 history convergence acceptance는 아니다.

M4 수정 후 수직 회귀 (`1342d2dd5b060df2e00a568f6ffeb8e88fdd2ba1`, macOS/Chrome): `IR_E2E_BROWSER_CHANNEL=chrome npm run test:e2e:cross-identity` 1/1 통과했다. 서로 다른 test identity의 두 Core process, 실제 2-of-3 local witness service, discovery/signaling, encrypted browser VOD playback 및 revoke denial 경로가 유지됐다. 실행 중 UI build가 생성한 embedded asset 변경은 원복했다. 이 시험은 same-host synthetic fixture이며 independent-node/WAN/external TURN/Docker/physical iPhone acceptance가 아니다.

2026-12-01 E2E runner 분리: 기본 production-process `npm run test:e2e`에서 다중 프로세스 marker 파일을 요구하는 replica lifecycle spec을 분리하고 `npm run test:e2e:replica-lifecycle` 전용 명령을 추가했다. 변경 후 기본 Chrome suite 23/23 통과, 전용 3-process replica Offer→explicit import→ciphertext readback/active lease suite 1/1 통과했다. 전체 frontend Vitest 60 files / 302 tests, typecheck, lint도 통과했다. 실행 환경에 Playwright Chromium이 없어 전용 시험은 설치된 system Chrome(`IR_E2E_BROWSER_CHANNEL=chrome`)에서 실행했다. 이는 same-host multi-process 통합이며 independent-node/WAN/TURN/Docker acceptance는 아니다.

### 2026-12-20 개발 브랜치 검증 범위

- M0/M4 — `745126d3`에서 Snapshot 필드 대소문자 별칭을 거부한다. 저장한 fuzz 입력 재생 및 15초 fuzz 584,317회 통과. 독립 구현 상호운용성 검증은 별도다.
- M2/M6 — `3ebc9554`의 `TestProductionHTTPClientAgainstIndependentWitnessServices`는 로컬 HTTPS 3개로 부분 PUT 실패, 재시작, 복원된 과거 체크포인트의 veto, 재동기화 및 quorum 상실을 race 3회 검증했다. 응답하지 않는 노드의 상충 이력이나 모든 witness의 동시 rollback은 검출을 보장하지 않는다.
- M5/M6 — `fced4ba0`에서 로컬 tombstone·권한 변경과 직렬화한 게시 콜백 직전의 권한 검사에 새 시각을 사용한다. 잠금 대기 이전의 시각을 재사용하지 않는다. `go test -race -run 'AuthorizeChain|Restore|Publication'` (authority, lease, server, replication) 통과. 원격 미관측 폐기나 이미 공개된 평문 회수는 보장하지 않는다.
- M7 — `9adc738a`에서 실제 staging 디렉터리 statfs와 미전송 suffix 길이를 비교한다. replication, witnessservice, identitywitness, authority, lease race 통과. 공간 부족 주입 및 부분 쓰기 중 ENOSPC는 검증했으나 물리 디스크 예약이나 NFS quota 검증은 아니다.
- M9 — `38df22c7` [50621639746](https://github.com/integrated-recorder/core/actions/runs/50621639746)에서 설치 전 토큰 형식 검사 실패. `3a71f07a` 수정 후 installer 53 통과, 1 skip. `3ebc9554` [50621967950](https://github.com/integrated-recorder/core/actions/runs/50621967950) Linux Docker 통과. 이 결과에는 `9b038e89`의 활성화 이후 검증 실패 주입·동일 generation 재시도 검사가 포함되지 않는다.

### M5/M6/M8/M9 — 복원 권한과 원격 검증

- `e0d6c52` [CI 50623562312](https://github.com/integrated-recorder/core/actions/runs/50623562312) 5개 작업과 [Linux Docker 50623562285](https://github.com/integrated-recorder/core/actions/runs/50623562285) 통과. RC12 신규 설치, 합성 archive, 활성화 후 실패 주입, pending 재시도와 재생성 검증이다. 실제 운영 데이터 이전이나 이후 커밋의 검증으로 승계하지 않는다.
- `a1e38935` — 기존 로컬 권한 이력만 남기고 Discovery/Witness를 제거한 HTTP 회귀시험에서 수정 전 200 및 평문 1개를 재현했다. 수정 후 503 및 0개다. 완전한 임시 복사본을 만든 직후 OwnerSubject quorum만 거절하는 대역으로 최종 게시 거부와 임시 평문 정리를 확인했다. `go test -race -count=3 -run TestReplicaRestoreHTTPCreates ./internal/server` 대상 통과. 기존 복사본은 로컬 읽기 권한으로 접근하며 복제 정책 변경으로 회수되지 않는다.
- `83bf9636` — `web/e2e/replica-lifecycle.spec.ts`에 원본 UI의 복원 권한 폐기, 수신 노드 서명 이력 동기화, view 권한 유지, 기존 복원 요청의 403 거부, 이후 Tombstone 전달을 연결했다. 브라우저 fixture의 초기 권한 부여는 시험 전용 서명 도우미를 쓴다. 같은 호스트의 독립 프로세스이며 외부 네트워크, 실기기, 장기 재조정 검증은 별도다.

- M7 — `cmd/control-plane/TestReplicaOfferPlannerUnconfirmedRenewalDoesNotProveCoverage`: 갱신 요청만으로는 제공자의 보관 동의를 연장할 수 없다. 수정 전 만료와 유예가 지난 뒤에도 새 Offer가 계획되지 않았다. 수정 후 승인된 만료 시각, 유예, 재배치 동의, 기존 용량 예약, 동일 제공자 중복 방지, 승인 영수증 반영을 구분해 검증했다. macOS `go test -race -count=50 -run TestReplicaOfferPlanner ./cmd/control-plane` 및 Control Plane·Lease 전체 race 통과. 독립 제공자 간 실제 장기 재배치 성공을 의미하지 않는다.


### 2026-12-20 동일 호스트 수집 → 복제 및 손상 판정

- M4/M5/M7/M8 — `d3aaa021`, `58832845`에서 `web/e2e/replica-lifecycle.spec.ts`의 합성 완료 녹화와 별도 암호화 구현을 제거했다. macOS Chrome `IR_E2E_BROWSER_CHANNEL=chrome npm run test:e2e:replica-lifecycle` 1건 통과. 시험용 HLS → Acquire 완료·봉인 → 카탈로그 ID 조회 → 동일 원본 프로세스 안의 Recorder Engine Unix IPC → Offer·명시적 수락 → 역방향 readback → 원격 재생 → 복원한 init 및 3개 segment SHA-256 대조 → 권한 폐기·재요청 거부 → Tombstone을 검증했다. 최초 시도는 수신 측 고정 카탈로그 때문에 readback 502였고, 제품과 같은 ReplicaSnapshots 조회를 연결했다. 별도 프로세스인 두 피어의 동일 호스트 시험이며 실제 방송, 독립 장비, 외부망, 장기 갱신·재키잉 증거가 아니다.
- M7 — `e97d08f0`에서 `TestReplicaIntegrityReconcilerFailsOnlyVerifiedOutboundMismatch`의 4분 경과 사례가 수정 전 12:04 대신 12:00을 기록했다. 두 번째 불일치 확인 시점부터 재배치 유예를 계산하고 만료·시계 역행·검사 취소 시 손상으로 확정하지 않는다. `go test -race -count=50 -run 'TestReplicaIntegrityReconciler|TestReplicaOfferPlanner' ./cmd/control-plane` 통과. 물리 저장소 손상 시험은 별도다.

### 2026-12-20 게시 시점의 로컬 권한 및 설치 완료 상태의 복구

- M5/M6 — `0e9b04a8`의 `TestReplicaRestoreHTTPCreatesReadOnlyByteExactCopyBehindCurrentCapability`에서 private stage에 copy.json 생성 후 별도 인증 Store로 로그아웃했다. 기존 200·평문 1개를 재현했고, 수정 후 로그아웃과 사용자 지정 역할의 export 제거 각각 403·잔여 디렉터리 0개다. tombstone → OwnerSubject → 로컬 인증 잠금 아래 최종 grant 시간 검증, rename 및 디렉터리 동기화를 실행한다. 이미 공개한 평문을 원격 회수하지 않는다. macOS authn, authority, lease, server, replication 패키지 race 통과.
- M9 — `7ea95f2b` [50629853744](https://github.com/integrated-recorder/core/actions/runs/50629853744)에서 설치 완료, Owner·Viewer 세션과 CSRF 사전 검사는 통과했으나 후보 컨테이너 unhealthy로 실패했다. `ff54c78a`의 TestBundledLocalProviderArchiveRoundTrip에 Engine 수집 매니저 재개를 추가하자 기존 합성 fixture에서 recording not found가 재현됐다. RC12 수집기가 초기화하는 LivePresentation과 두 media ordinal을 fixture에 채우고 live slot과 init 참조 검증을 추가해 storage.local 재시작 race 시험을 통과했다. 실제 사용자 데이터 마이그레이션과 구분한다.

### 2026-12-20 설치 완료 이후의 세대 전환과 Provider 용량

- M9 — `57483e570ebc63efa2387ca60529b1557d5d3e0b` [Linux Docker 50632166168](https://github.com/integrated-recorder/core/actions/runs/50632166168) 통과. 설치 완료 RC12의 세대 aae846ec → 후보 ef2138d0(기존 세 핀 일치) → 번들 HLS 변경 후 7d316849(두 이미지 HLS 해시와 각 catalog 일치, storage set·instance 동일)를 구분했다. 최종 검증 실패 후 pending 재개·재생성, Owner/Viewer 세션·CSRF, 격리 archive fixture와 공개 network config 보존을 검증했다. 실제 고객 설치와 외부 witness 통신은 검증하지 않았다.
- M7 — `17bbaa0a` 수락 없이 종료된 제안이 재개 후에도 24바이트를 차지하던 회귀 및 외부 노드의 영수증을 로컬 수락으로 처리하던 Store 경계를 수정했다. `6fb33955` 실제 staging 가용 블록과 미완료 수신량을 비교한다. macOS에서 ProviderSpace/Capacity 관련 race 10회, lease·replication·peerapi·control-plane 일반 및 race, 전체 vet/build 통과. 파일시스템 조회와 가용량 주입 시험이며 실제 NFS 고갈 시험은 남아 있다.
- M6/M8 — [50632166358](https://github.com/integrated-recorder/core/actions/runs/50632166358)의 Frontend에서 권한 부여/폐기와 Offer 재개 두 테스트가 5초를 넘겼다. 버튼 검색 범위를 좁히고 역할·표시·접근성 이름을 검증한다. 시간 제한은 유지했다. 로컬 typecheck·lint·306 tests·build 통과. 해당 실행의 same-host 브라우저 통과는 물리 모바일 증거가 아니다.

### 2026-12-20 복원 요청과 손상된 원격 객체

- M5/M6 — `0d01a3fa` 이전에는 중복 확인·epoch·이스케이프된 키·대소문자 별칭이 복원 요청 구조 검사를 통과했다(저장소 없는 fixture에서 503). 변경 후 400으로 거부한다. `70f8cad6`의 실제 HTTP handler 회귀시험에서 복원 준비 후 두 번째 로컬 Store 핸들이 서명된 폐기 결정을 반영한 경우, Discovery 두 곳이 이전 이력을 제공해도 게시 거부(403)·평문 잔여 0·폐기 지속을 확인했다. macOS server 대상 race 2회. 아직 도착하지 않은 원격 변경에 대한 보장은 없다.
- M2/M7 — `f7d129d0`의 macOS loopback Pion 통합 시험은 격리 Provider 파일의 같은 크기 바이트 변조를 두 번 읽고 복호화 거부·평문 출력 0을 확인했다. 잘린 파일은 온전한 범위 요청에 실패했다. peerapi·witnessservice·identitywitness·control-plane 대상 race 3회 통과. 세 개의 HTTPS Witness 서비스에서 부분 게시·재시작·구 이력 복원·재동기화·정족수 미달을 검증했다. 단일 프로세스 안의 독립 저장소 시험이다. 손상 판정 및 재배치 planner 시험과 실제 peer를 거친 재배치 완료 검증은 구별한다.

### 2026-12-20 Witness 게시 기한과 복제 현황

- M3/M9 — `2203d8ed` 이후 설치기는 호스트 사용자에게 TURN 비밀 파일 읽기 권한을 요구하지 않는다. 실제 서비스 UID로 실행한 Control Plane의 사전 검사가 설정을 검증한다. `798944f9` [Linux 50634832794](https://github.com/integrated-recorder/core/actions/runs/50634832794)에서 10001 소유 0400 임시 파일과 읽기 전용 마운트, pending 재시도 및 재기동을 확인했다. 예약 도메인을 사용했으며 외부 TURN 연결은 검증하지 않았다.
- M7/M8 — `139d9c71`의 요약 API는 미확정 연장을 제외하고 최종 확정 만료일을 표시한다. `798944f9`에서 308개 프런트엔드 단위 시험과 macOS Chrome 다중 프로세스 복제 시험을 통과했다. 복제 대상 UI에서 활성 상태와 4/4 객체를 확인했다. 이 흐름에 소유권 이전·재키잉·자동 갱신까지 연결한 시험은 아직 없다.
- M2/M5/M6 — `c2fceea6`의 비정규 서명 표현이 두 번째 집계에 포함되던 회귀와 가장 이른 서명 만료 시각 선택을 race 10회 검증했다. `e24b841d`에서 로컬 게시 잠금 대기 중 관측 만료·이력 불일치·시계 역행·기한 없는 verifier를 거부한다. macOS authority/identitywitness/witnessservice/server 대상 race 2회와 vet/build 통과. 외부 네트워크 지연 중 전역 최신성은 보장하지 않는다.

### 2026-12-20 복제 무결성 재검사와 키 세대 전환

- `6f2cbbabbab3c9516c2fb85fde0879547a447f0a`에서 [CI 5개 job](https://github.com/integrated-recorder/core/actions/runs/50635249768) 및 [Linux Docker RC12 전환](https://github.com/integrated-recorder/core/actions/runs/50635249774) 성공. 같은 SHA의 git archive에서 Chrome 다중 프로세스 수집·복제·복원 1건 통과. WebKit 첫 실행은 지정 버전 부재로 시작 실패, 캐시된 WebKit 2359로 재실행해 데스크톱 3건과 모바일 에뮬레이션 2건 통과. 물리 iPhone, 외부망 검증은 미실시.
- `fce32009`~`62036bdf`에서 서로 다른 객체의 일시 불일치가 손상으로 합산되던 문제, 파일명과 bundle epoch 불일치 수용, 최신 envelope 부재 시 이전 키 선택, Provider 권한 없는 자동 갱신을 각각 재현하고 수정했다. 같은 Snapshot의 이전 키 Lease는 용량에 계속 포함하며 현재 키 복제 목표에서는 제외한다. macOS에서 Control Plane의 ReplicaRenewal/Offer/Integrity 시험 race 10회 및 go vet ./..., go build ./..., Control Plane·replication·peerapi 일반 시험 통과. 예약 종료와 원격 삭제는 별개다. 현재 로컬 bundle 및 Lease 정보에 근거하며 저장소 전체가 과거로 복원된 경우의 전역 최신성을 보장하지 않는다.
- `fc7367a26442954bd90e5a0297ae2de172d02665`에서 암호화·재키잉 API의 data_key 생략만 저장 키 요청으로 처리한다. 중복·null·빈 문자열·잘못된 padding 거부, 명시적 DEK 버퍼는 요청 종료 시 clear. internal/server의 ArchiveReplica, ArchiveRequestKey, ResolveArchiveReplica, ReplicaLease, ReplicaRestore 대상 race 통과. JSON·전송 계층에서 발생할 수 있는 복사본의 물리적 소거는 보장하지 않는다.

### 2026-12-20 Witness 응답 수집·신원 전환·평문 게시 경계

- `7c92ea301baeccd1b7e0f8df9de7093333e6054c`에서 [CI 5개 작업](https://github.com/integrated-recorder/core/actions/runs/50636543800) 및 [RC12 → 후보 Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50636543878) 통과. 과거 RC9/10/11 전용 job은 실행 대상에서 제외됐다.
- `2773f7fe`의 TestReplicaRestoreHTTPCreatesReadOnlyByteExactCopyBehindCurrentCapability를 macOS에서 race 2회 실행했다. 평문이 비공개 스테이징에 준비된 뒤 별도 핸들에서 두 신원이 서명한 이전을 확정하면 403, 서명된 Tombstone을 영속화하고 암호문 1개와 번들 1개를 실제 삭제하면 409였다. 두 경우 모두 임시 파일 및 공개 복원본 0개. 선형화 지점은 로컬 Tombstone → OwnerSubject → 사용자 세션 잠금 안의 덮어쓰기 없는 rename이다. 게시된 평문의 원격 회수나 매체 소거는 입증하지 않는다.
- `47e3359b`에서 수집 중 만료된 Checkpoint 거부를 race 10회 확인. `71ca1a64`는 15초 Witness 수명이 5분으로 확장되던 오류를 수정하고 로컬 노드 폐기 및 원격 registry 갱신과 관측이 겹칠 때 거부한다. 이력 게시 테스트의 기존 모의 Witness는 기한을 제공하지 않아 409로 실패했다. 실제로 게시된 exact head에만 응답하도록 fixture를 수정하고 해당 시험을 race 2회 통과했다. 2-of-3은 운영자 독립성이나 모든 저장소의 동시 rollback 방지를 보증하지 않는다.
- `9711f8f5`: HTTP localhost의 secure context에서 DEK를 전송할 수 있던 브라우저 경로 재현 후 차단. 키 전달은 HTTPS same-origin, redirect error. HTTP 기반 모의 환경을 쓰던 HTTPS 성공 시험 3건은 HTTPS origin으로 수정하고 HTTP 거부를 별도로 검증했다. typecheck·lint·Vitest 61파일 310건·격리 출력 빌드 성공.

### M7 — 만료 처리와 승인 경합 (LOCALLY VERIFIED)

- `internal/lease/store.go`에서 만료 스캔 전에 도착한 수락·신규 갱신, 서명 검증과 권한 조회 중 기한이 지난 갱신 영수증을 저장 잠금 안에서 거부한다. 기한 내 기록된 pending 요청의 기존 복구 기한과 완료 영수증의 멱등 재전송은 유지한다.
- 수정 전 세 시나리오 모두 만료 시점에 성공을 반환했다. 수정 후 `go test ./internal/lease -count=1` 및 `go test -race ./internal/lease -run 'BeforeExpirySweep|RenewalExpiresWhile|TransferReadbackRestartRenew' -count=10` 통과. 테스트용 시계와 실제 파일 저장소를 사용한 패키지 검증으로, 노드 간 시계 오차·망 분할 검증은 별도다.

### 2026-12-21 M6/M8 — 제품 UI의 기본 권한으로 원격 재생

- `3892dbe3`의 [CI](https://github.com/integrated-recorder/core/actions/runs/50639485030) 5개 작업과 [RC12 Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50639485028) 통과. 이 시점 브라우저 복제 시험은 별도 스크립트로 1시간 권한을 만들었으므로 제품의 기본 기간을 검증하지 않았다.
- `web/e2e/replica-lifecycle.spec.ts`에서 테스트 전용 서명 스크립트를 제거하고 실제 OwnerSubject 생성, 녹화 조회·연결, Node별 보기·복제·삭제 승인·복원 권한 발급 UI를 거친다. 기존 코드에서는 기본 30일 기한이 32비트 밀리초 한도를 초과해 Chrome이 재생을 즉시 해제했다. 두 차례 재현했고 별도 빈 페이지에서도 30일 타이머가 0ms에 발화했다.
- 수정 후 macOS Chrome `IR_E2E_BROWSER_CHANNEL=chrome npm run test:e2e:replica-lifecycle` 통과. 동일 호스트 프로세스 간 Provider 동의·암호문 전송·재생·복원 해시 비교·권한 폐기·Tombstone까지 확인했다. 최초 수정 시험에서 원본 비교용 파일 경로 오류를 바로잡았으며 E2E를 타입 검사에 포함했다. 1/30/366일 만료와 취소는 가상 시계로 검증했다. 실시간 장기 재생, 외부망, 동일 브라우저 흐름 내 소유권 이전·재키잉·갱신 검증은 남는다.

### 2026-12-21 M6/M7 — 자동 복제의 계획과 저장 사이 상태 변경

- 이전 체크포인트 `18d93aa3` [CI](https://github.com/integrated-recorder/core/actions/runs/50640950159)와 [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50640950198)는 통과했지만 암호화 도중 정책·연결·키 세대·신원 최신성·기존 예약이 바뀌는 다섯 가지 주입 시험에서 각각 불필요한 Offer 두 건이 만들어졌다. 이 수치는 제어기 시험 대역에서 관측한 발급 건수이며, 실노드로 무단 전송됐다는 증거는 아니다.
- `cmd/control-plane/replica_offer_reconciler.go`는 암호화 후 snapshot과 키 세대, 연결, 신원, 권한 이력과 양쪽 grant를 재확인한다. 자동 Offer와 갱신의 기한은 두 grant chain 중 가장 이른 만료 이내로 제한된다. `internal/lease/store.go`는 영속 lease 잠금 아래 동일 시점의 목표·용량·Tombstone을 확인하고, 계획과 같은 OwnerSubject head의 Witness 관측 및 source grant를 검증한 뒤 권한 잠금을 유지하며 기록한다. Provider 동의는 별도이며, 이 작업이 전역 동시성이나 원격 변경의 즉시 관측을 보장하지 않는다.
- `go test -race -count=25 -run 'TestConcurrentConditionalOffers|TestReplica(Offer|Renewal)' ./internal/lease ./cmd/control-plane` 통과. 동일 파일에 대한 두 Store의 동시 수량 판정·멱등 재시도와 제어기 fault injection에 한정한다. `TestReplicaInboxHTTPImportsCrossIdentityCiphertextThroughPeerAPI/automatic_offer_bound_to_planning_head`는 두 Discovery handler, 실제 서명 이력과 로컬 저장소, 테스트 Witness로 잘못된 head와 저장 직전 관측 만료를 거부하고 최신 관측으로 저장한다. 독립 Provider 장애 후 재배치 acceptance는 별도다.

### M7 유지보수 단계별 시각 재검증
- 느린 peer 두 곳으로 40초 경과를 주입했을 때 이전 tick으로 새 Witness 서명 2개를 검증하면 미래 발급으로 거부됐다. 각 단계 시작 시 UTC를 다시 읽고 시계 역행·취소 시 남은 단계 실행을 중지한다. Witness 허용 오차는 변경하지 않았다.
- `go test -race -run 'TestMaintenance|TestReplica(Offer|Renewal)' -count=25 ./cmd/control-plane` 통과. 주입 시계와 실제 서명에 대한 단위 검증이며 외부망 지연 실증은 남아 있다.

### M8/M9 브라우저 시험 기동
- b186e3d1 [Docker](https://github.com/integrated-recorder/core/actions/runs/50643535995) 성공. [CI](https://github.com/integrated-recorder/core/actions/runs/50643535934)의 두 번째 서버 준비 중 ::1 TLS 리스너에 HTTP가 도착해 Chrome 시나리오가 시작되지 않았다. 원격 포트 번호는 로그로 확정할 수 없다.
- IPv6 서비스와 동일 번호의 IPv4 포트를 강제한 TestBrowserListenerAvoidsIPv6DiscoveryPort는 수정 전 실패, 수정 후 race 50회 통과. localhost를 쓰는 브라우저용 동적 HTTP 및 HTTPS 포트 선택에서 이미 사용 중인 IPv6 포트를 제외한다. 제품의 TLS 및 WebAuthn 정책 변경 없음.

### M6/M7 갱신 게시 및 M9 구형 lease 변환
- 기존 구현에서 일반 권한 확인은 허용하되 최종 공개 관측을 거절하는 시험으로 갱신 요청 및 수령 서명 저장을 재현했다. 수정 후 자동 갱신은 계획한 OwnerSubject head에 묶고, federated 요청·수령 모두 동기화 후 lease → authority 잠금 순서로 최종 검증부터 쓰기까지 보호한다.
- 구형 lease 파일 변환을 거부된 후보 상태와 분리했다. 구형 상태를 열어 후보 변경을 거절한 뒤에도 변경이 남던 fault injection이 수정 후 통과했다. 실제 RC12 운영 데이터 시험은 아니다.
- `go test -race -short -count=1 ./internal/lease ./cmd/control-plane ./internal/peerapi` 통과. 46f0b286 격리 복사본 Chrome 1건, WebKit desktop 3건 및 모바일 에뮬레이션 2건 통과. 실제 iPhone 검증은 남아 있다.

### M7 연속 갱신 중 수령 확인 유실
- TestAuthenticatedPionSessionServesCapabilityCheckedSnapshot에서 원본의 영수증 저장 직후 제공 노드의 저장소를 다시 열고 다음 갱신까지 겹치게 했다. 같은 신원·다른 신원 모두 수정 전 두 번째 갱신에서 충돌했고, 수정 후 마지막으로 저장된 정확한 서명만 다시 확인해 세 번째 갱신까지 양측이 일치했다.
- 로컬 Pion 전송, 실제 저장소 재열기 및 관련 세 패키지 race·전체 vet/build 통과. 이 시험은 프로세스 강제 종료, 외부망, 물리 디스크 장애 또는 브라우저에서 장기 갱신을 입증하지 않는다.

### M6/M7 수동 복제 및 읽기 검증의 권한 경계
- 신선한 게시 관측이 거부되어도 수동 Offer와 제공자 예약이 저장되며 읽기 도중 권한을 잃어도 active가 되는 경로를 재현했다. 제품의 federated 저장소에서는 읽기 종료 후 동기화하고 lease와 OwnerSubject 잠금 아래 현재 권한·기한·Tombstone을 확인한 뒤 저장한다.
- Lease fault injection race 25회, lease/replication/peerapi/control-plane race, vet, build 통과. 교차 신원 서버 시험은 기존에 키 생성부터 두 HTTP 요청까지 합산 20초를 초과해 504를 관찰했다. 요청별 20초로 분리한 뒤 race 통과. 두 갱신 쓰기 직전 Witness 만료를 주입하고 재개 후 양측 서명이 일치하는 시험 2회 통과. 서명한 Node와 실제 파일 저장소, 메모리 전송 및 시험용 Witness를 사용했다.

### 2026-12-21 M7/M8 복제 계약, 삭제 수신 및 실제 파일 관찰
- 00868c7d [CI 5개 작업](https://github.com/integrated-recorder/core/actions/runs/50644871920) 및 [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50644871925) 성공. 이후 변경은 별도 검증 대상이다.
- 03c782b1 자동 Offer·갱신은 암호문 저장소 → lease → 권한 순으로 잠금을 획득한다. TestKeyEpochsReturnsOnlyValidatedSnapshotBundlesNewestFirst race 15회로 이전 키, 손상된 최신 키, 겹치는 파일 잠금 및 재획득을 검사했다. 교차 신원 서버 통합 race 2회 통과.
- Chrome 시험에서 즉시 전달 이후 원본 계약은 terminating, 제공자 계약은 deleted였다. HTTP가 보고서를 버리고 ACK만 기록하던 경로를 복구 루프와 통합했다. ACK만 저장된 구형 상태도 재조회한다. Tombstone 관련 Go race 3회 통과. 한 노드가 제공자·송신자를 겸할 때 상대의 계약까지 보고해 실패한 문제도 같은 신원·교차 신원 Pion 시험으로 재현하고 수정 후 일반 및 race 3회 통과.
- 확장한 Chrome 제품 시험에서 Offer 선택만으로 예약되지 않음, 명시 동의 후 양쪽 active, 제공자 객체 4개, 삭제 후 양쪽 deleted와 제공자 파일 이름 소멸, 기존 평문 복원본 VOD 응답을 확인했다. 같은 호스트의 격리된 프로세스이며 원격 완전 삭제 증명이 아니다. WebKit 데스크톱 3건·모바일 에뮬레이션 2건 통과. 이 로컬 브라우저 실행은 양방향 계약 추가 수정 및 번역 변경 전의 격리 복사본이다. 프런트엔드 단위 316건·typecheck·lint·build 통과.

### M7 — 갱신된 계약의 무결성 검사
- 기준 01fbb6688ee35b3703c1f7336af08bde0ea965d6. 최초 Offer 권한을 거부하고 마지막 양측 서명 갱신의 권한만 허용하는 fixture에서 수정 전 읽기 0회로 실패했다. 이제 마지막 확정 기한과 같은 계약의 권한을 검사하고 동일 체인을 범위 읽기에 사용한다. 다른 서명 주체나 폐기된 갱신에는 이전 권한을 대신 사용하지 않는다.
- TestReplicaIntegrityReconcilerFailsOnlyVerifiedOutboundMismatch와 범위 검증 시험 race 25회, cmd/control-plane·internal/lease·internal/peerapi race 통과. 이 시험은 권한 교체를 모사한 스케줄러 시험이다. 같은 호스트의 Pion 시험은 별도로 전송과 양측 영수증을 검증하며 외부 네트워크 장기 갱신을 입증하지 않는다.
- 기준 커밋 [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50646820206) 성공. 격리된 RC12 설치 시험이며 후속 수정의 실증과 구분한다. 같은 기준의 로컬 WebKit desktop 3건, 모바일 에뮬레이션 2건, 설정 2건, 인증 이전 1건 통과. authority, archivesnapshot, cryptoarchive, signalingprotocol, identityprotocol의 fuzz 대상 8개 각각 12초 통과.

### M3/M5/M7/M8 — 같은 호스트의 브라우저 및 TURN 중계
- 기준 01fbb668 [CI 전체 5개 작업](https://github.com/integrated-recorder/core/actions/runs/50646820139) 및 로컬 vet/build, short 일반·race 각 71개 패키지 통과.
- 36fa4f0a 기반 변경에서 별도 Chrome 시험을 실행했다. 격리 checkout의 web에서 `IR_E2E_RELAY_ONLY=1 IR_E2E_BROWSER_CHANNEL=chrome npm run test:e2e:replica-lifecycle` 1건 통과(2.9분). 기본 직접 연결 시험을 유지한다. 임시 TURN 서버는 루프백만 허용하고 실행마다 별도 자격 증명을 만든다. 양쪽 ICE에서 직접 연결을 금지하고 할당된 중계 소켓의 누적 전송 16 KiB 이상을 요구했다. 자격 증명 누락 및 외부 중계 주소 거부 포함 backend race 5회 통과.
- 3개 시험 프로세스, 격리 녹화 fixture, 가상 인증기, 실제 Pion 및 Chrome의 복제 동의·암호문 전송·재생·복원·복원 권한 폐기·삭제 보고 경로 증거다. 외부 TURN 운영, NAT 직접 연결 실패 후 자동 대체, 독립 장비, 실시간 녹화와 장기 갱신·소유권 이전을 묶은 실증은 별도다.

### M2/M6/M7 · OwnerSubject Witness 복구
- `457d9a97`의 TestProductionHTTPClientAgainstIndependentWitnessServices에서 임시 HTTPS 서비스 3개와 서로 다른 키·상태 디렉터리를 사용했다. 복제 중지 정책을 한 곳만 수신하면 게시 정족수가 부족하고, 남은 두 곳이 예전 이력에 동의해도 관측된 최신 응답이 이를 거부한다. 과거 정책 백업을 연 한 곳의 불일치도 거부하며 정확한 후속 이력을 다시 게시한 뒤 수렴한다. 유효한 동일 순번의 다른 정책이 생기면 재시작과 다수 이력 재게시 뒤에도 동결한다. identitywitness, witnessservice, authority의 race 시험 통과.
- 이는 도달 가능한 상충 응답에 대한 거부다. 새 이력을 가진 모든 Witness가 단절되거나 다수가 함께 과거 상태로 복원되는 경우의 전역 최신성을 증명하지 않는다.

### M9 · 격리 오프라인 복원 게이트
- `82a89fbd`의 [Linux 시험](https://github.com/integrated-recorder/core/actions/runs/50648452569)은 기존 업그레이드·재시작 경로에 한정된다. 후속 RC12ToV020CandidateDockerTests에서는 마지막에 원본 시험 서비스를 정지하고, 소스 볼륨·녹화 bind·릴레이 파일을 읽기 전용으로 연결해 새 Compose 프로젝트의 독립 저장소에 복원한다. 기존 세션과 RBAC, UID/GID, provider pin, active generation, canonical fixture, TURN 설정을 다시 검사한다. 이 추가 게이트의 결과는 해당 커밋의 Linux 작업에서 판정한다.
- 임시 Linux 로컬 디스크와 합성 데이터만 사용한다. 실제 운영 백업·NFS·외부 Witness 동시 복구 및 과거 신원 상태의 재사용 안전성을 증명하지 않는다.

### 2026-12-21 M2·M3·M5·M7·M8 — 위임 폐기와 중단된 검사

- `76433c75`에서 동일 신원 양쪽 Node Key를 같은 최신 head에서 검사한다. 주기적 점검은 Witness 쿼럼 실패, 이전 head, 만료, 동결, 로컬 신원 읽기 오류 시 세션을 종료한다. 커서가 손상된 경우 발신을 중단해도 정리는 계속한다. 서명된 로컬 폐기는 네트워크 게시 전에 연결을 정리한다. 개별 명령의 권한 검사는 별개다.
- macOS arm64에서 `433c06b`의 staged tree로 `IR_E2E_BROWSER_CHANNEL=chrome npm run test:e2e:replica-lifecycle` 통과. 동일 호스트의 별도 프로세스가 제품 `peerapi.AuthorizeSession`을 공유한다. 위임 폐기 직후 양단 연결 종료, 아직 새 이력을 수입하지 않은 노드의 재접속 거부, 이력 수입 후 수신 프로세스 교체와 같은 Node ID·폐기 상태 유지, 재접속 거부, 로컬 복원본 init 및 media 4개 해시 일치를 확인했다. 기존 평문은 원격 폐기 대상이 아니다. 외부 NAT, 독립 장비, 실제 Control generation 전환은 포함하지 않는다.
- `c427fa0`에서 `go test -race -count=25 -run 'ReplicaIntegrity|VerifyRemoteReplica' ./cmd/control-plane` 통과. 둘째 객체가 중단될 때 재검사 위치는 같은 프로세스·Offer 해시·Lease revision에만 유효하다. 서명·권한과 완전한 객체 검사를 매번 다시 수행하고, 재시작·revision 변경·Offer 변경·다음 전체 검사에서는 첫 객체부터 시작한다. 단일 객체 전송이 제한 시간 안에 끝나지 않는 환경은 별도 검증이 필요하다.

### 2026-12-21 M2·M7·M9 — 최초 키 생성과 저장 동의

- 수정 전에는 Control 실행 후 처음 만든 Node Key가 이미 열린 Lease Store에 반영되지 않아 유효한 수락이 용량 검사 전에 거부됐다. `4c5de08f`는 로컬 키에서만 최초 유효 ID를 고정하고, 수락과 재시도 시 서명 검증 전 및 Lease 잠금 안에서 같은 키를 다시 확인한다. 키 누락·손상·교체 시 거부한다. macOS arm64에서 `go test -race -count=25 -run 'ProviderEnrollmentAfterStoreOpen|NodeKeyCorruption|ProviderCapacity' ./internal/lease ./internal/nodeidentity` 통과.
- `919a58ef`에 반영한 Provider UI 시나리오는 같은 호스트의 Chrome과 별도 프로세스에서 수신 노드 키를 최초 생성하고 재시작 없이 명시적으로 복제에 동의했다. `IR_E2E_BROWSER_CHANNEL=chrome npm run test:e2e:replica-lifecycle`에서 실제 파일시스템 여유 공간 검사, 전송, 재생, 복원, 위임 폐기, 수신 프로세스 재시작과 기존 복사본 해시 검사를 통과했다. 독립 장비·NFS 인수시험은 별도다.
- `4dc3cdd5`는 RC12 이관 후 세션을 통해 키를 생성하고 재생성·오프라인 복구 후 공개 ID와 키, 컨테이너 내부 소유권 및 모드를 검사하도록 Linux Docker 시험을 확장한다. 실제 운영 데이터는 사용하지 않는다.

### M2·M7·M9 후속 검증

- `f1ae949067e724226928623480b4f194f8db5786`의 [CI](https://github.com/integrated-recorder/core/actions/runs/50653520037) 5개 작업과 [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50653520114)가 성공했다. 이 후보에서 신규 Node Key의 재생성 없는 보존과 격리된 RC12 설치의 복원 시험을 확인했다. 운영 백업, 독립 노드와 실제 NFS는 검증하지 않았다.
- `68390971`의 설치기 단위시험은 활성화 전 실패에서만 이전 Compose 재기동을 허용하고 활성화 후 또는 상태 불명 시 금지한다. 세 경우 모두 동일한 pending 대상 재시도를 검증했다. macOS에서 `python3 -B -m unittest discover -s scripts -p 'test_install*.py'` 56개 중 55개 성공, Docker 1개 생략.
- `57337ef1`의 `TestCheckpointBeforeAcceptanceCannotCorruptStore`는 서명된 체크포인트가 수락보다 이르면 저장을 거부하고 기존 상태를 재조회하며 동일한 초는 허용한다. 기존 구현에서는 잘못된 기록이 수락됐다. macOS arm64에서 해당 시험 race 25회와 `go test -race -count=1 ./internal/lease` 성공. 이미 손상된 상태를 임의 복구하지 않는다.

### M0·M2·M5·M6·M8 — 재키잉과 소유권 이전의 제품 경로

- `970994fbd9a6cce183bb04fd0e7666eda09ebc8e` [CI](https://github.com/integrated-recorder/core/actions/runs/50655047461)와 [격리 Docker](https://github.com/integrated-recorder/core/actions/runs/50655047415) 통과. 아래 변경 전 기준이다.
- `6710fc36`에서 Engine IPC의 대문자 필드를 그대로 내보내 HTTP 200 이후 브라우저가 검증 결과를 거절하던 문제를 수정했다. 실제 Engine IPC와 재개방한 저장소를 브라우저 응답 9개 필드와 독립 대조했다. 수정 전 실패, 수정 후 일반 및 관련 race 3회 통과.
- `fc511607`은 Witness 설정·응답에서 Go JSON의 대소문자 및 유니코드 별칭을 거부한다. 수정 전 혼합 표기를 수락했다. 클라이언트·서버 일반 및 race 통과, macOS에서 `FuzzWitnessFieldNames` 15초 303,608회 통과. Quorum 응답은 전역 최신성 증명이 아니다.
- `5d0368a5`는 이전 전의 서명자가 새 제어자와 다르다는 이유로 정상 이력 게시·가져오기가 실패하던 경로와, 잘못된 최종 제어자 표기를 허용하던 오류를 수정했다. Discovery·authority·witnessservice·identitywitness 일반 및 race, 이전 이력 가져오기 race 10회 통과. 기존 제어자의 유효한 외부 서명만으로 수신자 동의를 대체할 수 없다.
- `e54c2f79`에서 인증 채널에 동시에 대기하던 3개 조회의 HTTP 504를 재현하고, 순차 조회와 이미 확인한 헤드 봉투 재사용으로 수정했다. HTTP 20초 제한은 그대로 유지했다. macOS arm64에서 `cd web && IR_E2E_BROWSER_CHANNEL=chrome IR_E2E_REKEY_TRANSFER=1 npm run test:e2e:replica-lifecycle` 통과(2.4분). Chrome 가상 인증기, 로컬 HTTPS와 별도 프로세스, HLS fixture의 실제 수집·봉인, 소스의 암호화 Offer, 다른 신원으로 접속, 두 epoch 매니페스트와 수신자 측 객체 검증, 양측 서명, 기존 권한 제거, 이전 해시 기반 잠금, 완료 서명과 이전 제어자의 재동기화를 확인했다. 타입 검사·lint·316개 단위시험·빌드 통과.
- 이 시험은 암호화 Offer에서 분기한다. 기존 복제·재생·복원·폐기와 갱신 검증, 이번 이전 시험을 한 Lease의 연속 수명주기라고 간주하지 않는다. 다중 스냅샷의 실제 네트워크 전송, 외부 NAT/TURN, 물리 iPhone과 독립 검토는 여전히 별도 게이트다.

### M5·M6·M7·M8·M9 — 복원 이후 이전, 손상 및 공간 부족

- `dd7126d4`에서 이전 시험 분기를 복원 뒤로 이동했다. 같은 macOS arm64 호스트에서 위 Chrome 명령으로 3.8분 통과. C의 명시적 수락·암호화 복제·재생·복원과 원본 4개 객체의 해시 일치 후 B에서 A로 재키잉·소유권 이전을 완료했다. C가 새 이력을 동기화한 후 기존 조회와 복원 권한이 사라지고 동일 요청이 403으로 거부됨을 확인했다. 이미 게시한 로컬 복원본의 재생 목록은 계속 접근 가능하다. 원격 평문 회수를 의미하지 않는다. 폐기·Tombstone과 갱신은 별도 경로다.
- `c9ecb06e`에서 인증된 Pion 채널로 3회 갱신 후 손상된 제공자 파일을 두 번 읽고 불일치 판정, 저장소 재개 후 실패 상태 유지와 삭제 보고를 검증했다(같은 프로세스, 시험용 권한 공급자, 관련 race 3회). `2a1bf4c8`에서 Control Plane이 유예 기간 후 권한 있는 다른 노드에만 한 번 Offer를 발행하고 수락을 대행하지 않는지 별도 fixture로 검증했다(race 10회). 실제 대체 노드까지의 연속 복구는 미검증이다.
- `7448dc61`의 Linux 전용 시험은 격리 Docker에서 UID 10001로 1 MiB tmpfs의 공간을 사전 확인 후 소진한다. 커널 ENOSPC, 체크포인트 보존, 공간 확보·저장소 재개 후 재전송과 전체 읽기를 요구한다. macOS에서는 Linux amd64 교차 컴파일과 기존 replication race 3회만 수행했다. NFS, 실제 운영 디스크 및 전원 장애는 별도다.
- `063d09a2` 이전에는 원자적 rename 직후 부모 디렉터리 동기화가 실패해도 같은 요청을 재시도하면 동기화 없이 성공했다. `TestRestoreCopyRetryRequiresDurableParent`에서 두 번째 시도 오승인을 재현했다. 수정 후에는 동일 파일을 유지하고 재검증한 뒤 최종 권한 보호 구간에서 동기화가 성공할 때만 응답한다. macOS에서 해당 race 10회 통과. 실패 주입 시험으로 실제 전원 손실 시험은 아니다.
- 선행 `6eff9b0f`의 [CI 5개 작업](https://github.com/integrated-recorder/core/actions/runs/50656934458) 및 [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50656934410)는 성공했다. 이 기록은 위의 추가 변경과 tmpfs 시험을 포함하지 않는다.

### M3·M8 — 실제 선택된 ICE 경로 확인

- `63f8249c`에서 관리자 세션 목록에만 현재 선택된 ICE 쌍의 직접 연결·TURN 중계 구분을 추가했다. 신뢰 결정, 권한 및 자동 복제는 이 값에 의존하지 않는다. 후보 주소와 포트는 전달하지 않는다. 미확인 상태는 직접 연결로 간주하지 않는다.
- macOS arm64에서 `go vet ./...`, `go build ./...`, peertransport·peerapi·web/e2e/backend race, server PeerSession race 3회, 프런트엔드 타입 검사·lint·316개 단위시험·빌드 통과. `cd web && IR_E2E_RELAY_ONLY=1 IR_E2E_BROWSER_CHANNEL=chrome npm run test:e2e:replica-lifecycle` 통과(2.4분). 별도 프로세스 양쪽의 실제 선택 쌍, 관리자 화면, 로컬 TURN 전송 관측, 복제·재생·복원·폐기·재시작을 함께 검사한다. 외부 NAT 및 물리 장비는 미검증이다.
- 선행 `6b389203`의 [전체 CI](https://github.com/integrated-recorder/core/actions/runs/50658248325)와 [RC12→후보 및 tmpfs ENOSPC](https://github.com/integrated-recorder/core/actions/runs/50658248323)는 성공했다. 격리 Linux Docker에서 UID 10001의 실제 커널 공간 부족과 재개를 확인했다. 구버전 진단용 작업 4개는 브랜치 조건으로 제외됐다. 실제 NFS 또는 사용자 백업 복구 증거로 사용하지 않는다.

### M0·M4·M9 — 라이브 V2 루트 교체와 재생 범위 조회

- `a6d83eee`의 [CI](https://github.com/integrated-recorder/core/actions/runs/50660143258)는 브라우저 작업(직접·중계·이전 포함)과 Go 일반·race, 프런트엔드는 성공했지만 서명 업데이트 3차 반복의 업데이트 전 첫 미디어 범위 요청에서 HTTP 500으로 실패했다. [격리 Docker](https://github.com/integrated-recorder/core/actions/runs/50660143057)는 통과했다. CI의 오류 본문은 13바이트로 잘려 실제 내부 오류까지 확정할 수 없다.
- `cebb13e4`의 `TestShardedRangeDuringProviderRootPublication`은 20개 미디어를 가진 V2 저장소에서 Stat 직후 유효한 루트로 교체한다. Go overlay로 이전 sharded_archive.go를 사용하면 500 recording storage operation failed, 변경 후 206과 정확한 원본 범위 및 Content-Range를 확인했다. 크기 변경이 재확인된 경우에만 4 KiB 이내의 독립된 새 조회를 한 번 허용한다. 연속 변경 및 비정상 형식은 실패한다. 쓰기·세대·아카이브 포맷은 변경하지 않았다.
- macOS arm64에서 관련 storage/server 범위 및 형식 시험 race 15회, 두 패키지 short, `go test -count=1 -timeout=30m -run '^TestProductionSignedUpdateAcceptanceE2E$' ./internal/runtimehost/bootstrap` 실제 프로세스 서명 업데이트 3회 반복 통과(238초). 로컬 제어 시험은 원격 실패와 같은 증상의 재현이며 원래 실행의 개별 요청에 대한 추적 증거는 아니다.

### M7 — 손상 복제본의 대체 배치와 동의

- 직전 `2006cc433f83f03ef2634a7e6a540c6cf467f6e4`의 [CI](https://github.com/integrated-recorder/core/actions/runs/50662383551)와 [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50662383585)는 성공했다. 아래 변경의 검증과 구분한다.
- `647127f3ae9852e5126b56a20af64f7805c609ce`에서 macOS arm64, `go test -count=1` 및 `go test -race -count=1`과 `go vet` 대상은 `./cmd/control-plane ./internal/lease ./internal/peerapi`이며 모두 통과했다. `go build ./...` 및 `go test -race -count=5 -run '^TestAuthenticatedPionSessionServesCapabilityCheckedSnapshot$/cross_identity_damaged' ./internal/peerapi` 통과.
- **LOCALLY VERIFIED**. 세 차례 갱신 및 두 번의 손상 확인 후 저장소를 다시 열고, 공통 배치 정책으로 손상 노드를 제외했다. 대체 노드에서 1바이트 부족 시 서명 수락이 게시되지 않았고, 용량 확보 및 명시적 승인 뒤 전송·역방향 검증·암호문 일치와 기존 실패 이력, 양쪽 삭제 보고의 재개를 확인했다. 중복 후보, 정렬되지 않은 삭제 기록, 잘못된 갱신 만료일도 별도로 검사했다.
- 같은 프로세스의 Pion 세션과 독립 로컬 저장소를 사용했다. 명시적 Offer와 실제 제품의 자동 Offer 발행 트랜잭션은 별도 시험이다. 외부 Witness와 독립 노드의 자동 재배치, 물리 삭제 보장은 이 증거에 포함되지 않는다.

### M5·M8·M9 — 복원본 범위 요청과 이전 설치의 Viewer 재생

- `99effff2` [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50664758027)에서 RC12 업그레이드 작업 성공. 다른 버전의 네 작업은 조건부 제외다. 다음 Viewer 검사는 이 실행에 포함되지 않는다.
- `9f1466ea` **LOCALLY VERIFIED**. 수정 전 복원본의 bytes=2-7 요청이 200과 전체 49바이트를 반환했다. macOS에서 `go test -run '^TestReplicaRestoreHTTP' ./internal/server` 일반 1회 및 race 2회 통과. 206, suffix, 범위 초과·다중 범위 416, 선택 범위 밖 손상 404 확인. 전송 전 전체 객체 digest 검증은 유지된다. 프런트엔드 typecheck, lint, 316 tests, build와 `IR_E2E_BROWSER_CHANNEL=chrome npm run test:e2e:replica-lifecycle` 1건 통과. 동일 호스트의 여러 프로세스에서 복원한 init 및 미디어 3개의 전체 SHA-256과 6바이트 부분 응답을 대조했다. Playwright 요청은 물리 iPhone 디코더의 시킹 시험이 아니다.
- `0a52efcc`에 추가한 `check_upgrade_vod`는 Linux Docker에서 RC12 Viewer 쿠키로 설치 전환 전후, pending, 재시작 및 오프라인 복원의 플레이리스트·init·미디어 순서·전체 및 부분 바이트를 검사한다. 합성 V2 데이터로 운영 NFS와 실사용자 이전을 대체하지 않는다. 로컬 installer unittest 56건 중 55건 통과, Docker 1건 제외.

### M5·M8·M9 — 로컬 복원본 재생과 실제 설치 HTTP 검사

- `bc50ad815aa422ccfd859c0f54acbbb2ac6a5881`의 [격리 Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50666183679) RC12→후보 작업 통과. Viewer 세션으로 초기 설치, 활성화 후 pending, forward recovery, 재기동, 별도 상태 볼륨 및 archive bind 복원에서 각각 Installed VOD PASS를 확인했다. 다른 4개 작업은 조건부 제외다. macOS에서 go vet/build 및 go test -short -count=1 ./... 일반·race 각각 71개 패키지 통과.
- `f087cb749af9bee8e533835369d38c805cb13059` **LOCALLY VERIFIED**. web에서 npm run typecheck, lint, test (62개 파일, 317건) 및 임시 출력 디렉터리 build 통과. 재생목록은 응답의 로컬 복원 ID에 대응하는 정확한 경로만 허용한다. 다른 ID·외부 URL·재생 불가능한 복원본은 플레이어를 열지 않는다.
- `IR_E2E_BROWSER_CHANNEL=chrome npm run test:e2e:replica-lifecycle`을 `IR_E2E_REKEY_TRANSFER=1`과 `IR_E2E_RELAY_ONLY=1`로 각각 실행했다. 전자는 재키잉과 소유권 이전, 후자는 loopback TURN과 복원 권한 폐기를 포함한다. 새 복원 거부(403) 후 기존 복원본의 로컬 재생 시간 증가, 2.25초 시킹 완료, 플레이어 닫기를 확인했다. 같은 호스트의 별도 프로세스 및 테스트 인증 환경이다. 로그의 추가 연결 대기 만료는 연결 장기 안정성을 입증하지 않는다. 외부망·실기기 검증은 남아 있다.

### M6·M7 — 수동 Offer 발행 및 수신 동의

- 이전 후보 `145b979b128034ff2524303a96d76aded9f50f0a`에서 [CI](https://github.com/integrated-recorder/core/actions/runs/50667584685) 5개 job 및 [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50667584601) RC12 전환 job 성공. 다른 조건부 Docker job 4개는 건너뜀. 이후 변경에는 이 결과를 승계하지 않는다.
- `d022c2870ab9d5cfe9b010eec9e487cbd9b8886f`에서 수동 발행과 동일 요청 재시도에도 source epoch 잠금과 witnessed authority head 검사를 적용했다. 수정 전에는 epoch 2 준비 뒤 epoch 1 새 요청이 성공했다. `TestReplicaInboxHTTPImportsCrossIdentityCiphertextThroughPeerAPI`에서 이전 세대의 신규 발행과 재시도가 거부되고 기존 revision이 유지되는지 확인한다.
- 수신자가 용량 부족으로 대기 중인 제안에 다른 원본 세션으로 재시도하면 원격 거부 시점에 이미 로컬 서명과 예약이 남던 오류를 재현했다. `TestReplicaOfferPagingCrossesDurableReceiverValidation`에서 수신 전과 영속 상태 재개 시 원본 Node, 선택한 제안 내용, 동의 없는 자동 재시도 거부를 검사한다. 목록에서 선택하면 UI가 `expected_offer`를 보내며 직접 ID 입력은 사전 조회가 없어 표시값 비교 대상에서 제외된다. 두 경로 모두 원본 Node와 서명 검증을 요구한다.
- `6a40a115d20f1e58ecf394ade007453d07880e07`의 수신 경계에 대해 macOS에서 Go vet/build, 변경 과정의 6개 패키지 short 테스트, HTTP 통합 race 3회, 최종 peerapi·Control Plane 재개 회귀 race 3회, 웹 typecheck/lint/317 tests/build 통과. HTTP 테스트는 메모리 전송 링크를 사용한다. 자동 재개는 최초 동의를 생성할 수 없다. 실제 브라우저 전송 및 Docker 검증은 별도 게이트다.

### M2·M5·M6·M7·M8 — 수신 동의와 평문 공개 직전의 권한

- `e1bea9b2481261cd96be20dfe878a2aa6f573726`에서 [CI 5개 job](https://github.com/integrated-recorder/core/actions/runs/50670666570)과 [RC12 → 후보 Docker](https://github.com/integrated-recorder/core/actions/runs/50670666551) 전환 성공. 아래 후속 변경의 결과와 구분한다.
- `57be0ccb2cf48f504ecd9a299387e90c458aa0db` 이전에는 HTTP 인가 후 logout을 주입해도 수신이 200, active, 서명 영수증 저장으로 끝났다. 이후 `TestReplicaInboxHTTPImportsCrossIdentityCiphertextThroughPeerAPI`에서 403, offered, 영수증 없음, 정상 세션 재시도 성공을 검증했다. 수신자 대신 원본 grant를 재사용하는 경우도 거부한다. `TestReplicaConsentChecksBothIdentityWindowsAfterSessionLock`은 양쪽 유효기간 경계와 시계 역행을 검사한다.
- `5542d19e826594973f7a0dd1d71283421a9dab39` 이전에는 staging된 복원본의 최종 OwnerSubject witness 조회 중 복구 루트가 대상 Node를 폐기해도 HTTP 200, 복사본 1개였다. 이후 `TestReplicaRestoreHTTPCreatesReadOnlyByteExactCopyBehindCurrentCapability/local_node_revoked_after_staging_before_publication`은 403과 잔여 복사본 0개를 확인한다. 원격 폐기의 전역 동시 반영이나 이미 공개된 평문의 회수를 입증하지 않는다.
- 위 변경과 `444e257ce777b54a405c8f7842a6cb6b34371097` UI를 포함한 macOS 작업 트리에서 Go vet/build, server·lease·peerapi·authority·globalidentity·replication·control-plane short 통과. 관련 5개 패키지 선별 race 2회, 웹 typecheck/lint/test(317)/build, Chrome `IR_E2E_REKEY_TRANSFER=1 npm run test:e2e:replica-lifecycle` 통과. 승인 화면 표시, 제안 전달, 암호화 재생·복원·재키잉·이전은 동일 호스트 다중 프로세스 검증이다. 설치기 unittest 56건 중 55개 통과, Docker 1개 생략. 실기기·외부 NAT·독립 운영 저장소·독립 보안 검토는 별도다.

### M2·M3·M5·M6·M7·M8·M9 — 프로세스 재기동, 복원 공간 및 갱신 경계

- `616769036eed0bce754c8e6383ecb85857a5ffb6`의 [CI 50672407176](https://github.com/integrated-recorder/core/actions/runs/50672407176)는 **실패**. Go 일반·race, 프런트엔드와 Production process E2E는 통과했지만 Chrome 수신자의 재키잉 완료 POST가 실패했다. 당시 상태 코드가 남지 않아 원인은 미확정이다. [Linux Docker 50672409300](https://github.com/integrated-recorder/core/actions/runs/50672409300)은 RC12 전환 작업 통과, 다른 조건의 4개 작업 제외. 로컬 macOS arm64에서 해당 코드의 vet/build 및 short 일반·race 각 71패키지 통과.
- `843399e0` **LOCALLY VERIFIED**. `go test -race -count=5 -run '^TestDirectoryAndWitnessProcessRecovery$' ./internal/witnessservice` 통과. localhost HTTPS Discovery 2개, Witness 3개의 독립 프로세스에서 1곳 부분 게시, quorum 실패, 재시작, 이전 상태 복원으로 인한 충돌 거부 및 재게시를 확인했다. 자식 실행 파일은 일반 빌드다. 모든 운영자의 동시 롤백이나 Byzantine 합의는 보장하지 않는다.
- `7c6df32c`에서 한 회차의 Offer 한도를 채워도 앞선 카탈로그 조회 실패·다른 Archive ID를 보고한다. 수정 전 두 경우 모두 정상 Offer 한 건과 nil 오류, 수정 후 정상 Offer 한 건과 snapshot_lookup. 대상 race 10회 및 Control Plane 전체 일반·race 통과.
- `7865e1b0`에서 평문 쓰기·sync 실패와 암호문 검증 오류를 분리했다. replication race 2회 및 Linux amd64 교차 컴파일 통과. 별도 Linux Docker 단계에서 1 MiB tmpfs의 전량·부분 공간 부족, 미게시 및 임시 파일 정리, 재개 시 권한 거부, 허가 후 동일 바이트·멱등성 확인. 실제 NFS와 운영 볼륨은 범위 밖이다.
- `a5ac9f44`에서 같은 호스트 Chrome TURN 전용 경로의 암호화 VOD 및 복원본 모두 진행과 2.25초 탐색을 확인했다. `73e16bc3`은 갱신 재시도 시 저장된 Offer의 발행 노드와 세션 상대를 대조한다. 수정 전 잘못 지정한 모의 세션에서 서명 함수 호출을 3개 시나리오로 확인했다. 실제 외부 전송 증거는 없다. 수정 후 peerapi 일반 1회·race 3회 통과.
- `95b76f2b`에서 이력 재검증 한 번의 고정 신원 머리값 조회를 7회에서 2회로 줄였다. 현재 머리값은 별도로 확인하고 다음 검증에 조회 결과를 재사용하지 않는다. 기한 경과·동결·과거 Witness 조회 실패 거부 포함 대상 race 5회, 프런트엔드 타입·lint·317개 단위시험·빌드 통과. E2E 실패 시 제한된 오류 코드만 출력한다.
- `3b4c81a5`에서 같은 IP의 OwnerSubject 조회 120회 뒤 signaling이 429로 거부되던 문제를 수정했다. 로컬 Chrome의 양쪽 Discovery 429와 연결 종료, 별도 HTTP 회귀시험의 429를 확인했다. 기존 원격 재키잉 실패와 동일한 원인인지는 확인되지 않았다. Discovery 일반·race 및 Witness 서비스 race 통과.

### M0·M2·M5·M7·M8·M9 — 복원 장애 및 설정의 실제 적용 시점

- `de1b90928bc0e55316f70b30fc661277b4db0330` [CI 50674855525](https://github.com/integrated-recorder/core/actions/runs/50674855525) 5개 작업 통과. Chrome 직접 연결·loopback TURN·재키잉 및 이전·Passkey 복구와 노드 폐기·교차 신원 재생 포함. 이전 재키잉 실패는 재발하지 않았지만 원인의 소급 확정은 불가능하다.
- 같은 SHA의 [Linux Docker 50674855463](https://github.com/integrated-recorder/core/actions/runs/50674855463) RC12 전환, 독립 볼륨 복원, Viewer VOD 및 제한된 tmpfs에서 ENOSPC 발생 후 암호문 재개와 평문 복원 재시도 통과. 다른 조건의 4개 작업은 제외됐다. 실제 사용자 백업·NFS·물리 노드가 아니다.
- 같은 SHA에서 macOS arm64 Playwright WebKit 데스크톱 3건·모바일 에뮬레이션 2건과 setup 3건, installer 55건(로컬 Docker 1건 제외), RC12 계정·아카이브·설정 회귀 race 통과. `FuzzParseSignedGrant`, `FuzzParseAuthorityEvent`, `FuzzWitnessFieldNames`, `FuzzParseSnapshotCanonicalRoundTrip` 각각 30초씩 통과했다. 실제 iPhone과 독립 보안 검토는 남아 있다.
- `57f9187c`는 실행 중 Control Plane이 읽은 한도와 다음 시작에 적용할 한도를 분리한다. 저장 가능 범위는 0~2^50 바이트의 정규 십진 문자열이다. 0은 계약상 상한만 없애며 디스크 여유 검사와 명시적 동의는 유지된다. 설정 API와 UI 회귀시험, 프런트엔드 317건·빌드·lint·타입 검사, Go vet·빌드·관련 race 통과. `21776fb8`의 Docker 검사는 RC12에서 넘어온 Viewer 쓰기 거부, 관리자 저장 전후와 재기동·오프라인 복원 후의 설정값을 구분한다. 실제 복제 수락에서의 용량 차감은 별도의 lease 시험 범위다.

### M5·M8·M9 — 중단된 평문 복원과 대규모 목록

- 이전 후보 `99537346d1d5e0a667d36fe7508ef6268f38f437`의 [CI](https://github.com/integrated-recorder/core/actions/runs/50676566251) 5개 작업 및 [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50676566286) RC12 전환 작업 통과. Docker의 조건부 작업 4개는 제외됐다.
- `f488795be4cef5aa5d50ea5db4f22848db101fc4` (LOCALLY VERIFIED, macOS). 수정 전 임시 디렉터리 1,025개에서 목록 오류와 재기동 뒤 잔여 24개를 재현했다. 수정 후 잠금 없는 식별 가능한 임시 작업만 전수 정리한다. 영구 복사본을 삭제하거나 활성 작업 및 구형 익명 작업을 정리하지 않는다. 1,003개 합성 ID에서 32개씩 정렬·누락·중복을 검증했다. 페이지 도중 앞쪽에 추가된 ID는 새 조회에서 보인다. 실제 1,003개 아카이브의 부하 시험은 아니다.
- `go test -race -count=1 -run 'ReplicaRestore|Restored|Restore' ./internal/replication ./internal/server`, 복제 패키지 일반 시험, 전체 Go vet/build, 웹 typecheck/lint/318건/build 통과. 같은 호스트 Chrome의 `IR_E2E_REKEY_TRANSFER=1 npm run test:e2e:replica-lifecycle`은 수집·복제·재생·복원·재키잉·소유권 이전을 통과했다. 별도 장비, NFS 및 iPhone 시험은 포함하지 않는다.

### M7·M9 — 객체 내부 재검사와 연속 설치 실패

- `f2632a1069d6c026663cd98ea7d6602dde900433` [CI](https://github.com/integrated-recorder/core/actions/runs/50678360542) 및 [격리 RC12 Docker 전환](https://github.com/integrated-recorder/core/actions/runs/50678359973) 성공. 이 결과는 아래 후속 수정의 원격 검증과 구분한다.
- `040d47f2dc816cd4aa26651c5cfb200e59379b3c` (LOCALLY VERIFIED). 중단된 2구간 객체를 재검사할 때 기존 4번의 요청이 3번으로 줄었다. 같은 프로세스·Lease revision·Offer 해시·객체에 한해 완료한 구간의 SHA-256 계산만 재개한다. 매번 권한을 재검증한다. 불일치 판정은 이월하지 않고 같은 호출에서 전체 재검사를 거쳐야 손상으로 판단한다. macOS에서 복제·Control Plane·Peer API 일반 및 race, vet/build, 대상 race 10회 통과. 단일 구간조차 끝나지 않는 회선과 실제 외부망 장애는 미검증이다.
- `1929c27d348c8a0f0491e5546d9459734c49f0dd` (LOCALLY VERIFIED). 준비 확인 실패 후 이미지 사전검사까지 실패하면 Compose 시작 표시가 사라지던 문제와 버전 없는 업그레이드 재시도가 릴리스를 재선택하던 문제를 각각 재현했다. 설치기 단위 시험 55건 통과, 로컬 Docker 1건 제외. Linux RC12 전환 시험은 활성화 후 버전 없는 재시도에서 새 릴리스 조회를 금지한다.

### M2·M5·M8·M9 — 브라우저 세션 종료와 로컬 복원본 식별

- `55e18dcb2b9e1b4d4a2e7e77553a837b3e5f61c8` [CI](https://github.com/integrated-recorder/core/actions/runs/50679650784) 5개 작업과 [Linux RC12 전환](https://github.com/integrated-recorder/core/actions/runs/50679650855) 통과. 활성화 후 버전 없는 재시도, 재시작 및 tmpfs ENOSPC 검증을 포함한다. 로컬 Go short 일반·race 각각 71개 패키지 통과.
- `694e7e03` (LOCALLY VERIFIED). 페이지를 숨긴 뒤 도착한 성공 응답이 정리된 세션에 표시되는 현상을 재현했다. 화면 이탈과 컴포넌트 제거 시 복원 POST 중단을 요청하고 늦은 응답을 무시한다. 이미 공개된 평문은 취소나 삭제를 보장하지 않는다. 웹 320건·typecheck·lint·build 통과. 로컬 Chrome 중계 전용 복제·재생·복원·폐기·재시작 통과. 외부 TURN이나 실기기 증거는 아니다.
- `2183fd23` (LOCALLY VERIFIED). 복사본의 디렉터리와 ID를 함께 바꾼 경우 및 재시도 시 다른 순번을 수용하던 문제를 재현했다. 결정적 ID, 원본 이력, 재생목록 해시와 V1의 원본 좌표·길이·해시를 검증한다. 로컬 메타데이터 일관성 검사는 악의적인 로컬 관리자의 모든 파일 재작성에 대한 진본성 증명이 아니다. Go vet/build와 `go test -race -count=1 ./internal/replication ./internal/server -run 'Restore|Replica'` 통과. 최초 제한 환경에서 Engine IPC 소켓 bind가 거부되어 임시 로컬 IPC 허용 환경에서 다시 실행했다.

### M0·M3·M9 — 프로세스 경계 및 Linux 네트워크 격리

- 이전 후보 `cd43fcbaec24dacfb8c52fcd329cef8964bb80b1`의 [CI](https://github.com/integrated-recorder/core/actions/runs/50680897460) 5개 작업과 [RC12 Docker](https://github.com/integrated-recorder/core/actions/runs/50680897487) 통과. 이후 변경에는 별도 검증이 필요하다.
- `TestPeerTransportSeparateProcessRelay`는 임시 TURN 서버와 노드별 단기 자격 증명으로 두 프로세스의 양측 UDP relay 후보, 인증된 메시지 송수신, 크기 제한, 재시작 후 Node ID를 검사한다. `TestPeerTransportDockerNetworks`는 Linux Actions에서 같은 내부 브리지의 직접 연결과 분리된 두 내부 브리지의 릴레이 연결을 구분한다. Discovery 저장소와 TURN은 runner에 있으며 신원 조회는 고정된 시험용 이력을 사용한다. 독립 운영 노드의 최신성 합의, 인터넷 NAT, 외부 TURN 장애 전환은 이 시험으로 입증하지 않는다.

### M3·M7·M8 — 암호문 손상과 재시도

- `ed5aa5225cfc72619180eb3cfe51412a43c9f414` [CI](https://github.com/integrated-recorder/core/actions/runs/50682769637) 5개 작업 및 [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50682769646) RC12 전환·격리 브리지 두 경로 통과. 이 결과는 다음 두 변경의 검증으로 승계하지 않는다.
- `6d5e1deeeb330b66a8e8bec3cb021adae2c84c90` macOS에서 `go test -count=1 ./internal/lease ./internal/peerapi ./internal/replication` 및 같은 범위 `-race` 통과. 수정 전 동일 신원·교차 신원 Pion 세 사례에서 활성 계약 재요청이 전송 전이 오류로 거부됐고, 전이 처리만 고치면 활성 체크포인트 응답이 거부됐다. 수정 후 양쪽 revision 불변, 일반 전송의 active 응답 거부 및 확정된 갱신 기한 경계를 확인했다.
- `116bf66346aaf21b060ad8e9fe2c5f2bba0d3024` macOS 로컬 `web` typecheck·lint·320 tests·build 통과. 격리 소스에서 `IR_E2E_BROWSER_CHANNEL=chrome npm run test:e2e:replica-lifecycle` 1건 통과. 활성 계약 재시도 성공 → 수신 객체 마지막 바이트 변조 → 재검증 502 및 손상 파일 유지 → UI에서 같은 키 세대의 새 Offer 생성(키 전송 없음) → 수신자 재동의 → 암호문 SHA-256 및 파일 목록 복구 → 재생·복원·폐기·두 계약 삭제 상태·재시작을 확인했다. 자동 재배치나 독립 운영 환경의 실증은 아니다.

### M7 — 복제 파일 게시 및 읽기 불확실성

- `eb9d870ee2b50d246ca06ecfa8376fd0255d3a21`에서 암호문 최초 게시, 손상 파일 교체 및 최종 Snapshot·Bundle 기록은 수신 노드의 복제 저장소 잠금 아래 Lease 잠금을 획득한다. 이력 revision·Offer·상태·확정 기한·Tombstone을 검사하고 파일 게시까지 Lease 잠금을 유지한다. 이 경계는 해당 노드의 정상적인 저장소 사용자를 직렬화한다. 원격 권한 변경의 동시 전파나 로컬 관리자에 의한 임의의 파일 교체를 차단한다는 보장은 없다.
- macOS `go test -race -count=1 ./internal/replication ./internal/lease` 및 관련 세 패키지 vet 통과. 수정 전 읽기 중 EIO, 마지막 바이트 직후 EIO, stat보다 짧거나 긴 읽기 모두 손상으로 오인했다. 수정 후 네 경우 모두 교체 근거로 사용되지 않는다. `TestRepairRechecksConsentAndObservedFileAfterStaging`은 승인 거부와 inode 교체에서 대상·임시 파일을 확인한다. `TestReplicaPublicationHoldsLeaseLockAndRejectsStaleState`는 별도 파일 핸들의 비차단 잠금 실패, 오래된 revision·다른 Offer hash·만료·삭제 결정을 확인한다. 실제 NFS 오류는 주입하지 않았다.

### M7 — 만료된 Offer 이후 대상 순회

- `76143a5c`의 배치 함수에 `TestReplicaOfferPlannerRotatesExpiredDestinations`를 적용하면 미시도 노드 및 가장 오래전에 종료된 노드 대신 정렬상 첫 노드만 재선택하는 두 사례가 실패한다. 이제 같은 OwnerSubject·Archive·Snapshot·key epoch에서 유예 기간 후 후보별 마지막 종료 시각으로 우선순위를 정한다. 다른 선택지가 없으면 재제안할 수 있다. 수신 동의, 용량, 손상 노드 제외, 발행 직전 권한 검증은 그대로 유지한다.
- `TestReplicaOfferPlannerPagesConnectedProviders`는 128개 초과 시 뒤쪽 후보도 검사하며 중간 이탈·순회 재개를 처리하는지 확인한다. 커서는 프로세스 재시작 시 초기화되며 권한 상태가 아니다. macOS에서 `cmd/control-plane`과 `internal/lease` 일반·race·vet 및 `go test -race -count=50 -run TestReplicaOfferPlanner ./cmd/control-plane` 통과. 129대 이상 독립 노드 부하 시험은 아니다.
- 직전 SHA `76143a5c57fd9840ee43096abf61d7076a65fa15`의 [CI](https://github.com/integrated-recorder/core/actions/runs/50685037736) 및 [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50685037810)는 성공했다. 독립 브리지 간 직접 후보 허용 상태에서 TURN 대체 및 강제 릴레이, 공유 브리지 직접 연결을 구분한다. 실제 외부 NAT·TURN 증거로 사용하지 않는다.

### M2·M6·M9 — 복원 Witness 재가입 전 검사

- 직전 후보 `dca34811de8f84662277b771d2aa1304923244f4`의 [CI](https://github.com/integrated-recorder/core/actions/runs/50687368237)와 [Docker](https://github.com/integrated-recorder/core/actions/runs/50687368228)는 통과했다. 아래 검사는 그 이후의 변경이다.
- `cmd/identity-witness`의 `backup-inventory`와 `verify-restore`, `internal/witnessservice/restore.go` 및 `internal/identitywitness.Client.ExcludingWitness`를 연결했다. 별도 보존한 head·전환 승인 목록의 해시를 대조하고, 자신의 키를 제외한 기존 정족수로 모든 신원과 OwnerSubject를 새로 조회한다. 운영 절차와 한계는 [Witness 명세](PROTOCOL_WITNESS_V1.ko.md#witness-백업과-재가입-전-대조) 참조.
- macOS에서 세 패키지 vet·일반·race 통과. `go test -race -count=10 -run 'TestProductionHTTPClientAgainstIndependentWitnessServices|TestLegacyApprovalStateIsBound' ./internal/witnessservice` 통과. 동일 프로세스의 HTTPS 서버 3개로 자체 응답 제외, 부분 게시, 오래된 백업과 동결, 동기화 후 재검사 및 전환 기록 유실을 검사했다. 실제 독립 운영자 재가입과 전체 클러스터 동시 롤백에 대한 보장은 아니다.
- `TestDirectoryAndWitnessProcessRecovery`는 별도 프로세스에서 백업 목록을 생성한다. Linux에서는 격리한 루프백 IP SAN과 자식 프로세스 전용 CA 번들을 사용해 실제 CLI로 현재 백업, 잘못된 목록, 오래된 head, 수렴 후 재검증을 실행한다. macOS는 이 네 하위 시험을 명시적으로 건너뛴다. CI의 Discovery and witness process recovery 단계에서 각 결과를 별도로 확인한다.

### M3·M9 — 설치기 및 Pion ICE 설정 경계

- `e357d18a`의 [CI](https://github.com/integrated-recorder/core/actions/runs/50689508033) 및 [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50689508030)는 통과했다. 복구 CLI의 current·wrong-inventory·stale-head·caught-up 네 하위 시험이 모두 Linux에서 실행됐다.
- 그 이후 `scripts/test_install.py`의 `test_ice_uri_contract_matches_peer_runtime`에서 기존 검증이 URI 경로, 빈 쿼리 값 등을 허용하고 잘못된 IPv6에서 예외를 노출함을 재현했다. Control Plane의 장기 설정과 세션 검증도 같은 URI 검사를 사용하도록 했다. 지원하지 않는 STUN TLS를 평문으로 대체하지 않는다.
- macOS에서 installer 56건 통과·Docker 전용 1건 제외. `internal/peertransport`·`cmd/control-plane` vet 및 일반·race 통과. `TestConfiguredICEURIsReachPion`과 `TestTURNAuthConfig` 계열 race 30회 통과. Pion PeerConnection 생성은 주소 형식 호환성만 확인한다. 외부 TURN 서버 도달성, TLS 신뢰 및 실제 WAN 경로는 별도 검증이 필요하다.

### M8 원격 재생 재인증과 위치 복구

- 직전 후보 `9e608684`의 [CI](https://github.com/integrated-recorder/core/actions/runs/50691235456) 및 [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50691235476) 통과. 이후 변경의 원격 결과와 구분한다.
- `remote-archive-browser.test.tsx`에서 트랙 변경 후 폐기된 플레이어의 오류가 현재 키까지 지우는 현상을 재현했다. 현재 인스턴스의 오류만 처리한다. 연결이 끊기면 키를 폐기하며 재인증 후 신원·노드·소유 주체·권한·아카이브·스냅샷·키 세대가 모두 일치할 때만 트랙과 위치를 이어간다.
- macOS 프런트엔드 321건, 타입 검사·린트·빌드 통과. `replica-lifecycle.spec.ts` Chromium 동일 호스트 다중 프로세스 direct 경로에서 세션 목록 한 번을 빈 응답으로 대체한 뒤 재인증 및 암호화 VOD 위치 복구 통과. 실제 네트워크 단절·외부 TURN·물리 iPhone 검증은 별도다.

### M3·M5·M8 — 재생 키 획득 도중 권한 변경 및 실제 세션 종료

- 직전 후보 `cd2cd910`의 [CI](https://github.com/integrated-recorder/core/actions/runs/50693098722) 5개 작업 및 [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50693098703) 대상 2개 작업 통과. 이 후보의 브라우저 단절 시험은 응답 대체 방식이었다.
- 이후 `remote-archive-browser.test.tsx`에서 키를 여는 동안 세션 또는 grant가 사라졌다가 돌아올 때 이전 DEK가 남는 문제와 재인증 전 두 번째 단절에서 잘못된 안내를 재현했다. 첫 비동기 작업 전부터 권한을 추적하고, 브라우저가 관찰한 철회·만료·모호한 신원·단절은 진행 중인 요청도 취소한다. 뒤늦은 키 반환 및 Passkey 옵션, 재인증 전 권한 소실을 포함한 25건 통과. macOS 전체 325건·타입 검사·린트·빌드 통과.
- `replica-lifecycle.spec.ts`는 원본 프로세스의 인증된 DELETE로 실제 세션을 종료한다. 수신 측에서 단절과 영상 숨김을 관찰하고 새 연결을 명시적으로 요청한다. 양쪽 ICE 경로와 재인증·새 키 봉투·암호문 재요청·재생 위치를 검증한다. 직접 및 loopback TURN 경로를 동일 호스트에서 실행한다. 외부망 NAT 장애·자동 재접속이나 브라우저가 관찰하지 못한 권한 변화에 대한 증거로 사용하지 않는다.

### M9 — 독립 설치 시험과 RC12 사용자 정의 역할

- `e9f3c047`에서 WebKit 설정 시험과 복제 시험을 겹쳐 실행하면 4173의 다른 서버가 health 요청에 응답했다. 파일 상태는 uninitialized, HTTP 상태는 ready로 두 건 실패했다. `eebcb983`의 시험 실행기는 각 Runtime Host의 루프백 포트를 분리하고 재시작 시 유지한다. macOS에서 격리 사본 두 개를 동시에 실행해 Chrome·WebKit 설정 각 2건과 각 실행에 포함된 Chrome 계정 마이그레이션 1건씩 통과했다.
- `scripts/test_storage_provider_linux_acceptance.py`의 RC12 시험은 Owner 및 Viewer+사용자 정의 역할의 배정·실효 권한·세션을 비교하고, 별도 볼륨에 복원한 뒤 사용자 정의 역할의 감사 권한만 회수해 같은 세션의 403과 VOD 접근을 검증한다. 임시 macOS Runtime Host에서 계정 생성·권한 조회·회수 검증 함수 통과. Linux 이미지 전환·볼륨 복원은 동일 SHA의 Docker 실행 결과를 별도로 확인해야 하며 실제 사용자 NFS 복구 증거가 아니다.

### M5·M6·M8 — 소유권 이전 후 재생과 공급 권한 폐기

- 선행 커밋 `873b6ba49c7b863675f9d773c32c07aaf9b7bfd2`의 [CI](https://github.com/integrated-recorder/core/actions/runs/50709650180)와 [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50709649942)는 성공했다. 아래 변경은 이 결과에 포함되지 않는다.
- macOS 같은 호스트의 세 프로세스와 Chrome에서 `cd web && IR_E2E_BROWSER_CHANNEL=chrome IR_E2E_REKEY_TRANSFER=1 npm run test:e2e:replica-lifecycle`을 실행했다. 이전 직후 새 소유자가 공급·열람 권한을 명시적으로 발급해도 기존 공급 노드의 head 요청이 409로 거부되던 현상을 재현했다. 변경 후 실제 녹화부터 암호화 복제·복원·재키잉·소유권 이전을 거쳐 새 소유자의 가상 Passkey로 세션 키를 받고 재생·탐색했다. 이전 키 세대의 매니페스트는 403, 공급 권한 폐기 후 head는 409로 차단됐다.
- `TestTransferSessionKeyRequiresConcurrentSupplierAndViewGrants`는 브라우저 없이 세션 키 세대 목록과 봉투 요청을 직접 검사한다. `TestTransferredSnapshotMatchesSignedBundleHistory`는 두 Snapshot을 가진 격리 카탈로그에서 공개 매니페스트로 계산한 이력과 원본 검증 결과의 일치, 이전 매니페스트 누락·순서 오류·다른 이력 거부를 검사한다. 두 테스트와 이전·세션 키 회귀 테스트를 race 모드로 10회 실행했다.
- **LOCALLY VERIFIED**. 독립 운영 노드, WAN, 실제 보안키 및 iPhone은 이 시험에 포함되지 않는다. 과거 Snapshot 요청은 양쪽 세대의 공개 매니페스트가 필요하며 긴 이력의 WAN 지연은 미검증이다. 권한 폐기로 이미 받은 평문을 회수할 수 없다.

### M5·M9 — 복원본의 로컬 인가와 실제 마운트 구분

- `3833a79b30cbe7d9e371422345ba865e19d63622`의 `TestReplicaRestoreHTTPCreatesReadOnlyByteExactCopyBehindCurrentCapability/local_playback`은 macOS에서 race 통과. 내보내기 권한이 사라진 로컬 계정은 읽기 권한으로 기존 사본에 접근했다. 다른 인증 저장소 핸들에서 읽기를 제거하고 내보내기만 허용하자 같은 세션의 목록, master·track 재생 목록, 객체 범위 요청에서 GET과 HEAD가 모두 403을 반환했다. 사본의 보존 및 삭제 정책은 변경하지 않았다.
- `TestStorageLocalSeparateArchiveRestart`는 macOS에서 실제 storage.local 실행 파일을 빌드하고 두 번 기동해 같은 공급자 세트로 V2 합성 아카이브를 읽었다. 파일시스템에서 미디어 바이트도 직접 대조했다. Linux에서는 아래 전용 시험이 UID/GID와 파일시스템 유형까지 확인한다. CI의 tmpfs 성공을 NFS 성공으로 집계하지 않는다.

#### 격리된 Linux NFS 재현 절차

전용 Linux 개발 러너에 로컬 Docker Engine·Compose와 go.mod가 요구하는 Go를 준비한다. 운영 공유 경로나 백업을 사용하지 않는다. 별도 NFS 테스트 export에 비어 있고 러너가 목록을 읽을 수 있는 디렉터리를 준비한다. UID/GID 10001이 해당 디렉터리에 하위 디렉터리를 생성하고 삭제할 수 있어야 한다. 마운트, 권한, 소유권은 시험이 변경하지 않는다.

```sh
IR_RUN_ARCHIVE_MOUNT=1 IR_NFS_SCRATCH=/mnt/isolated-nfs/empty-test-dir \
  python3 scripts/test_storage_provider_linux_acceptance.py ArchiveMountAcceptance -v
```

`IR_NFS_SCRATCH`를 생략하면 CI와 동일하게 tmpfs만 사용한다. 두 모드 모두 잘못된 파일시스템과 쓰기 금지 경로의 거부를 먼저 확인한다. NFS 모드는 컨테이너 내부 statfs가 NFS가 아니면 쓰기 전에 실패한다. 랜덤 하위 디렉터리에만 합성 데이터를 쓰고 테스트 종료 시 해당 디렉터리만 제거한다. 성공해도 다중 클라이언트 일관성, 네트워크 단절, NFS 서버의 디스크 고갈, 실제 운영 설치 이전은 별도 검증 대상이다.

### M8 — WebKit 시험 범위

- macOS arm64의 격리된 `3833a79b` checkout에서 Playwright WebKit 2359를 사용했다. `cd web && npm run test:e2e:peer-mobile` 2/2, `node e2e/run-playwright.mjs --config=playwright.peer-webkit.config.ts` 3/3 통과. 암호화 미디어의 재생·탐색과 Go 세션 봉투 벡터를 검증하고 데스크톱에서 QR 복호를 확인했다. 실제 iPhone Safari나 외부 피어 연결, 실제 Passkey 사용의 증거는 아니다.

### M4·M9 — 기록 중인 V2 루트의 원자적 교체

- [e52da2aa CI](https://github.com/integrated-recorder/core/actions/runs/50714406417)는 Go 일반·race, 프런트엔드, Chrome 복제·소유권 이전에 성공했으나 Production process E2E 첫 iteration에서 20개 미디어 게시 직후 상세 API가 500을 반환했다. 동일 SHA의 macOS 서명 업데이트 3회와 [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50714406588)는 통과했다. CI에는 내부 오류가 남지 않아 아래 경쟁이 당시 발생했다고 단정할 수 없다.
- `TestRecordingDetailWhileLocalProviderHashesReplacedRoot`는 실제 HTTP 핸들러와 storage.local의 Stat을 사용하고 나머지 읽기는 동일한 합성 V2 데이터로 처리한다. 열린 루트의 해시를 읽는 동안 다른 공급자 인스턴스가 같은 바이트를 원자적으로 재게시하면 `166e8e71`에서 500을 재현했다. 파일이 교체돼 기존 파일의 링크가 0개일 때만 기존 FD를 폐기하고 고정된 부모에서 한 번 다시 열어 검사한 뒤 200 및 20개 세그먼트를 확인했다.
- macOS에서 상세·범위 회귀시험 race 20회, `TestReadRootDuringAtomicPublication` race 50회, storage·storageprocess·storageproto·storagelocal short race, vet 및 build 통과. 취소, 삭제, 링크 삽입, 제자리 변경은 성공 처리하지 않는다. 이 시험은 과거 운영 서버의 번들 실행 파일 import 장애나 NFS 특유의 unlink 처리에 대한 증거가 아니다.

### M7 — 긴 읽기 검사 중 갱신 및 배치 내 시각 재검증

- `65adf077` 기반 변경. 기존에는 전송과 전체 읽기 검사가 끝나야 다음 갱신을 실행할 수 있었다. 만료 처리는 계속되지만 갱신 시도가 밀렸다. 이제 갱신과 나머지 작업은 각각 하나씩만 실행하며 Control 전환 시 둘 다 취소하고 종료를 기다린다.
- `TestMaintenanceRenewalsContinueDuringReadbackAndJoinOnHandoff`는 읽기 작업을 막은 상태에서 갱신 오류, 다음 tick 재시도, 만료 처리, 중복 실행 방지와 종료 대기를 확인한다. `TestReplicaRenewalReconcilerBeginsOnlyOwnerApprovedDueRenewals`는 모의 시계로 두 번째 요청의 시각, 만료 경계, 시계 역행, 최신성 상실을 확인한다. 수정 전 네 사례에서 이전 시각을 재사용했고 수정 후 통과했다. 실제 서명 요청 생성까지의 시험이며 기존 저장소가 만료된 요청을 승인했다는 의미는 아니다.
- macOS arm64에서 `go test -race -count=50 -run 'TestMaintenance|TestExpiryLoop|TestReplicaRenewal' ./internal/lease ./cmd/control-plane` 통과. 독립 노드의 지연과 부하에서 갱신 기한 준수는 별도 검증 대상이다.

### M7 — Provider의 로컬 보관본 가용성과 갱신

- `c40d2732`에 갱신 전 파일 제거 회귀시험만 적용했을 때 `TestAuthenticatedPionSessionServesCapabilityCheckedSnapshot`의 세 경로에서 모두 서명 호출에 도달했다. 수정 후 누락, 잘림, 0644 파일에서 서명과 새 pending 기록이 모두 차단됐다. 재시작한 Provider에서 파일 누락 시 기존 pending 서명과 revision이 유지되고 복구 후 원본의 ACK를 다시 받아 3회 갱신이 수렴했다.
- macOS arm64, 같은 프로세스의 실제 Pion 세션과 임시 영속 저장소. `go test -short -count=1 ./internal/lease ./internal/replication ./internal/peerapi ./cmd/control-plane` 및 동일 범위 race, vet, `go build ./...` 통과. 실운영 NFS 지연이나 원격 Provider의 물리 보존을 증명하지 않는다.

### M5·M6·M8 — 복원 DEK 전송 전 권한 확인

- `b5a7f116`에 브라우저 시험을 먼저 적용하면 이전 목록 조회 뒤 복원 권한 폐기·교체·만료, 로컬 Node 변경, 원격 연결 단절 다섯 경우 모두 모의 복원 요청이 발생했다. 이는 키 송신 경계의 결함이며 무권한 평문 게시가 성공했다는 증거는 없다. 수정 후 전송하지 않는다. 동의 범위 변경, 사전 확인 거부·응답 불일치·도중 폐기도 회귀시험에 포함했다.
- macOS arm64에서 프런트엔드 334개 시험, 타입 검사와 린트, 서버 복원·라우팅 race 3회, 서버 vet, Go 전체 빌드 통과. 로컬 Chrome 다중 프로세스 E2E는 사전 확인 본문의 필드 목록과 Node·Snapshot·epoch 응답, 실제 복원과 이후 재생을 검사한다. 독립 WAN·물리 iPhone 증거는 아니다.

### M4·M7·M8·M9 — 복제본 응답, 갱신, RC12 감사 이력

- M4/M8 · LOCALLY VERIFIED. `6dc760ad`의 원격 탐색기는 다른 노드·아카이브 응답이나 예상 순번과 다른 이력을 가용성 실패로 제외하지 않고 선택을 거부한다. 503은 비교하지 못한 노드로 표시한다. macOS에서 web의 npm run typecheck, lint, test(355건), build 통과. UI 응답 모의 시험으로 전역 최신성을 입증하지 않는다.
- M7 · LOCALLY VERIFIED. `66a73d00`에서 현재 예약보다 길게 갱신할 수 없는 체인을 건너뛰되 양측 권한 검증을 유지한다. `go test -race -count=3 ./cmd/control-plane -run Renewal` 통과.
- M7 · LOCALLY VERIFIED. `0beeeca7` 이전에는 삭제된 Lease를 다시 열고 대기 중인 갱신을 요청하면 세 경우 모두 명령 서명까지 도달했다. 갱신 성공이나 삭제 취소는 관측되지 않았다. 수정 후 macOS 로컬 소켓에서 `go test -race -count=3 -run TestAuthenticatedPionSessionServesCapabilityCheckedSnapshot ./internal/peerapi` 통과. 서명 전 저장 상태를 검사하고 실제 변경은 계속 BeginRenewal이 검증한다. 동일 프로세스 Pion 시험이다.
- M9 · [이전 시험](https://github.com/integrated-recorder/core/actions/runs/50755461528)은 RC12 초기 설치에서 실패했다. 해당 태그의 관리 저장소는 role_created를 허용하지 않는다. `510a8c2a`는 RC12에서 지원하는 user_created 이벤트의 Owner와 Viewer ID를 확인하고 이관·재시작·복구 전후 이벤트를 비교한다. 시험용 계정이며 기존 운영 데이터의 복구 증거로 사용하지 않는다.

### M4/M5/M6/M7/M8 — 지정 스냅샷과 복제본의 복구 봉투

- `0b3b0996` · LOCALLY VERIFIED. 한정된 archive.view가 목록에서 누락되던 현상을 재현했다. 서버·peer·웹 테스트에서 정확한 ID의 조회와 재생만 허용하고 head, 다른 ID, 폐기 후 재사용을 거부한다. 전체 이력 확인이 필요한 이전 소유자의 non-head는 제한된 권한으로 탐색하지 않는다. macOS에서 프런트엔드 363건, lint, typecheck, build 및 서버·peerapi·authority의 short race 통과.
- `e46e779a` · LOCALLY VERIFIED. 수정 전 복제본을 다시 열면 암호문만 남고 Owner 봉투가 없었다. Pion 통합 시험에서 재시작 후 저장된 봉투와 테스트 전용 오프라인 키로 원본 바이트를 복구하고, 교체 Provider로 재배치 및 Tombstone 후 봉투 삭제를 확인했다. 서버 통합 시험은 수신자에게 노드 로컬 DEK가 없음을 검사한다. 잘못된 세대·수신자 및 0644 봉투를 거부한다. `go test -race -count=10 -run TestProviderActivationRequiresDurableRecovery ./internal/lease`로 readback 중 권한 상실, 저장 실패와 재시도를 확인했다.
- `89058acf` · 같은 호스트 다중 프로세스. `IR_E2E_WEBKIT_RECEIVER=1 npm run test:e2e:replica-lifecycle`에 C의 복제본을 B의 브라우저가 역방향으로 조회하고 키 봉투·암호문을 받아 재생·탐색하는 검사를 포함했다. 동일 시나리오의 macOS 개발 실행은 통과했다. 최종 활성화 순서 변경 이후의 실행은 해당 SHA의 CI로 별도 확인한다. B도 실행 중이므로 원본 서버 전원 차단 시험은 아니다. 복구 키 자체는 서버에 보내지 않는다. 물리 iOS, 독립 WAN, 운영 백업 및 독립 보안 검토는 미검증이다.

### M7–M9 복제 갱신과 복원본 보존 (c517299f)

- M7 badc6baf · LOCALLY VERIFIED. peerapi/replication/lease 및 cmd/control-plane의 Go race 검사 통과. Pion 통합에서 갱신과 재시작 후 재전송 시 로컬 복구 봉투 누락·변조를 거부한다. 외부망 검증은 별도다.
- M8 9e3f98ed · LOCALLY VERIFIED. web의 376개 테스트와 타입 검사·린트·빌드 통과. 합의된 Snapshot의 키 공급자 선택 중 빈 결과 또는 명시적 peer timeout만 다음 후보를 허용한다. 권한 실패 및 키 선택 후에는 전환하지 않는다.
- M9 c517299f · PARTIAL. TestUpgradeRecoveryFixture 통과, Linux amd64 테스트 바이너리 빌드 성공. RC12 전환 이후 합성 암호문·서명 봉투·게시 사본을 생성하고 컨테이너 재생성과 오프라인 백업 복구 뒤 원본 바이트를 확인하는 Docker 단계를 추가했다. 로컬 설치기 검사 56건 통과, Docker 1건 제외. CI 실행 및 실제 사용자 데이터 이전은 별도 증거가 필요하다.

### M7–M9 갱신 중 누락 봉투 수리와 재연결

- `7df9b990e57bfc4be9cfc8dceaf95236fa09243f` · [CI](https://github.com/integrated-recorder/core/actions/runs/50763376186) 6개 성공. [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50763376269) 개발 작업 2개 성공, 과거 브랜치 작업 4개 제외. RC12 설치→개발 이미지 업그레이드 후 생성한 합성 암호문·봉투·게시 사본의 재생성 및 오프라인 복구를 포함한다. 실제 사용자 설치와 독립 운영 Witness 복원은 미검증.
- `ce52ac23beb2f036463406782033fc7f84bbaa10` · LOCALLY VERIFIED. macOS에서 원본 갱신 대기 중 전체 import 재시도가 checkpoint에서 거부됨을 확인했다. 별도 봉투 복구 경로로 `TestAuthenticatedPionSessionServesCapabilityCheckedSnapshot` race 3회, `TestRepairEnvelopeFencesPendingTerm` race 5회 성공. 서명 충돌 파일은 자동 교체하지 않는다. peerapi·lease·replication·control-plane 일반 및 race 검사, 전체 vet/build 성공.
- 같은 제품 코드에서 web 검사 381개와 typecheck/lint/build 성공. `IR_E2E_RELAY_ONLY=1 IR_E2E_WEBKIT_RECEIVER=1 IR_E2E_BROWSER_CHANNEL=chrome npm run test:e2e:replica-lifecycle` 1건 통과. 기존 공급자만 재접속하고 Epoch가 변경된 경우 재생을 거부하는 조건은 UI 단위시험이 검증한다. 로컬 TURN과 데스크톱 WebKit이며 외부망이나 물리 iPhone 시험이 아니다.

### M6–M9 권한 폐기와 갱신 재시도 (20c64d04a710b19b1b2751a9ac0d9a157275d23e)

- `3809911c` [CI](https://github.com/integrated-recorder/core/actions/runs/50765203610) 6개와 [Docker](https://github.com/integrated-recorder/core/actions/runs/50765203657) 개발 작업 2개 통과. macOS에서 identityprotocol·cryptoarchive·archivesnapshot·authority의 7개 Fuzz 함수를 각 30초 실행해 통과했다.
- M7 · LOCALLY VERIFIED. 만료 순간 미확정 요청·확정 요청·확정 영수증 재전송과 제공자 조회가 성공하던 4개 실패를 재현했다. `ea0c2aca`에서 검증 후 기한·영속 상태를 확인한다. 별도 Store가 권한 검사 중 Tombstone을 기록하는 2개 사례를 포함해 `go test -race -count=20 -run TestRenewalReplayCannotCrossDeadlineOrDeletion ./internal/lease` 통과. 관련 5개 패키지 일반·race 및 전체 vet/build 통과.
- M6/M8 · LOCALLY VERIFIED. macOS 동일 호스트의 `IR_E2E_REKEY_TRANSFER=1` Chrome 다중 프로세스 시나리오에서 수신자의 새 Epoch 재생·탐색 후 공급자 권한을 폐기했다. 성공했던 head·manifest·암호문 범위 URL 재요청은 모두 409 peer_session_not_connected로 거부됐다. 이미 받은 데이터의 회수를 의미하지 않는다. 별도로 WebKit 수신기와 로컬 TURN 경로 통과.
- M9 · `539c0bc7`에서 Linux tmpfs 쓰기 불가 원인 구분과 초기화 전 복원 권한 대조를 추가했다. macOS에서 설치기 56건 통과, Docker 1건 제외, Linux amd64 시험 바이너리 교차 빌드 성공. 실제 NFS는 별도 게이트다.

### M5·M7·M8 — 복제 확정 시점과 복구 자격 증명 (728aaf0621786329408e38ff0cd92c4db32bd9f6)

- 이전 후보 c8bc487c의 [CI](https://github.com/integrated-recorder/core/actions/runs/50768382868)와 [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50768382787)는 그 SHA에만 해당한다.
- 9404d369 — 같은 프로세스의 Pion 시험에서 키 교체 이후 최초 readback 활성화와 갱신 영수증 확정이 각각 성공하던 현상을 재현했다. 수정 후 `TestAuthenticatedPionSessionServesCapabilityCheckedSnapshot/rotate_` 세 경우가 race 모드 3회 통과했다. 이미 확정된 영수증은 상태 변경 없이 재응답한다. macOS에서 peerapi, replication, lease, storageprocess, cmd/control-plane 일반·race 시험과 전체 vet 및 build 통과.
- 728aaf06 — Web UI의 복구 문구·파일을 사용 시작, 권한 변경, 만료, 연결 해제 때 비우는 회귀시험 포함 390개 통과. typecheck, lint, build 통과. React 상태와 입력란을 비우며 브라우저 메모리의 물리 소거는 보장하지 않는다.
- 같은 호스트에서 `IR_E2E_RELAY_ONLY=1 IR_E2E_WEBKIT_RECEIVER=1 IR_E2E_BROWSER_CHANNEL=chrome npm run test:e2e:replica-lifecycle` 1건 통과. 실제 프로세스 간 복제, 재생, 복원, 폐기, tombstone, 재시작 범위다. 독립 WAN·물리 iPhone·운영 이전은 미검증이다.

### M2·M3 — 연결 확정과 권한 재검사 (5acd00affbebac280ab99f4a688bd6f1d990c5eb)

- 선행 a1ff99fb의 [CI](https://github.com/integrated-recorder/core/actions/runs/50772407584)와 [Linux Docker](https://github.com/integrated-recorder/core/actions/runs/50772407598)는 통과했다. 아래 전송 계층 변경 전 결과다.
- macOS의 로컬 Discovery·TURN 시험에서 양쪽 각각 마지막 signaling 검사 이후 권한을 철회해도 세션이 반환되는 상황을 재현했다. 명령 인가 우회가 입증된 것은 아니다. 수정 후 `go test -race -count=6 -run ^TestSignalingRevocationDuringHandshake ./internal/peertransport` 통과. 다른 신원 경로의 Hello 거부, 정상 경로의 재전송 거부, 제어 채널 종료 직후 대기 종료도 검사했다. peertransport, peerprotocol, peerapi, cmd/control-plane 일반·race 시험과 전체 vet 및 build 통과.
- 동일 소스에서 `npm run test:e2e:replica-lifecycle` Chrome의 IR_E2E_REKEY_TRANSFER=1 및 로컬 TURN의 IR_E2E_RELAY_ONLY=1 IR_E2E_WEBKIT_RECEIVER=1 각각 통과. 전자는 녹화부터 키 교체·이전까지, 후자는 복제·재생·복원·폐기·재시작을 검사한다. 서로 다른 시나리오이며 독립 장비·실제 NAT 및 물리 Safari 증거는 아니다.

### M7–M9 — 만료 처리 전 재시도와 RC12 인증 (17c67485a8fc8f36d6b8f6743b3c4d0216f59fa7)

- 6c302fcf의 [CI](https://github.com/integrated-recorder/core/actions/runs/50774537682)와 [Docker](https://github.com/integrated-recorder/core/actions/runs/50774537651)는 이 변경 이전의 증거다.
- 45b8640c에서 만료 처리 전 서명 수락·전송 재시도와 양쪽 active 영수증 오판을 수정했다. macOS의 임시 저장소 및 같은 프로세스 Pion 시험에서 원본과 수신 노드 각각의 기한, 응답 중 수신 노드 만료, 재시작 후 pending과 확정 기한을 구분했다. 해당 회귀시험 race 3회, 관련 Go 5개 패키지 일반·race, 전체 vet·build 통과.
- 2bd8cc6f에서 재생 인가 대기 및 재생 중 중복 인증과 추가 복구 입력을 차단했다. Web 391건, 타입·lint·build, 같은 호스트의 WebKit 수신기와 로컬 TURN을 이용한 다중 프로세스 복제·복원·폐기 E2E 1건 통과. 물리 Safari와 WAN은 미검증이다.
- 17c67485에서 RC12 Viewer의 기존 세션 유지와 별개로 후보 재시작 후 같은 암호로 새 세션을 발급받아 원래 사용자 ID를 검증한다. 로컬 Python 검증기 3건 및 설치기 56건 통과, 별도 실 Docker 신규 설치 1건 미실행. 실제 RC12 사용자 설치와 NFS는 별도 검증 대상이다.
