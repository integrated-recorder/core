# 독립 신원 최신성 Witness 프로토콜 v1

상태: 설계 승인, 로컬 제품 경로 통합. 이 문서는 Discovery mirror의 일치만으로 서명 이력의 전역 최신성을 증명할 수 없다는 M2/M6 한계를 해소하기 위해 독립 witness 신뢰 모델을 정의한다. `internal/identitywitness`의 receipt 검증 클라이언트가 Global Identity 및 OwnerSubject 원격 권한 경로에 연결되어 witness 미설정·실패 시 fail-closed한다. `internal/witnessservice`와 `cmd/identity-witness`는 내구성 history store, HTTPS 서비스, 오프라인 키 생성, 설정된 quorum으로의 제품 이력 게시 및 기존 이력의 복구 키 서명·로컬 운영자 승인 절차를 제공한다. 이는 별도 운영자가 관리하는 세 witness 배포, 실제 trust 설정, 독립 노드 수용 시험 또는 전역 최신성 acceptance가 완료됐다는 뜻은 아니다.

## 신뢰 경계

- Discovery는 광고와 공개 서명 이력의 전달 수단이다. witness 키, 최신성, 권한을 결정하지 않는다.
- Witness는 Discovery와 별도로 운영되는 단조 증가 checkpoint 서비스다. witness endpoint와 Ed25519 공개키는 로컬 관리자가 out-of-band로 고정한다. Discovery가 제시한 키는 신뢰하지 않는다.
- 기본 운영 정책은 독립된 운영자가 관리하는 3개 witness 중 2개 서명 quorum이다. 동일한 고정 집합에서 두 정족수가 겹치도록 임계값은 전체 키 수의 절반을 초과해야 한다. 교집합의 Witness가 이중 서명하거나 과거 상태로 돌아간 경우까지 안전함을 보장하지 않는다. 키 개수가 2개 미만이거나 quorum에 이르지 못하면 외부 신원 기반 관리 동작은 거부한다. 서로 다른 공개키가 서로 다른 운영자나 인프라를 보장하지는 않는다.
- witness private key는 각 witness 서비스에만 둔다. Recorder에는 공개 trust root만 저장한다.
- 운영자는 Runtime Host에 `IR_IDENTITY_WITNESS_CONFIG`로 strict JSON trust 설정을 전달한다(최대 32 KiB). Host는 이를 Control Plane 자식에만 그대로 전달하고 Recorder Engine에는 전달하지 않는다. 크기 초과나 NUL이 포함된 설정은 원문을 전달하지 않고 Control Plane witness 기능만 fail-closed 처리하므로 로컬 녹화는 계속된다. 유효 크기의 JSON/schema와 공개키 pin 검증은 Control Plane이 수행하며 설정 내용은 로그에 기록하지 않는다.

## Checkpoint

Checkpoint는 subject kind (`global_identity` 또는 `owner_subject`), stable ID, decimal-string sequence, 정확한 signed-event head hash, 256-bit query nonce, 짧은 발행·만료 시각 및 witness key ID를 포함한다. Witness는 RFC 8785 호환 canonical bytes의 domain-separated Ed25519 서명을 반환한다. Client는 응답마다 새 nonce를 사용하고, 고정된 trust set의 서로 다른 witness가 quorum을 이룬 동일 subject, sequence, head, nonce 응답만 수락한다. 오래되거나 미래 시각인 receipt, 재전송된 nonce, 서로 다른 유효 head, 알 수 없는 key는 fail-closed다.

정족수 계산은 정규 인코딩·서명·주체·nonce·이력·시간 검사를 모두 통과한 서로 다른 영수증만 한 번씩 센다. 일치한 영수증의 유효기간이 서로 다르면 가장 이른 만료 시각을 사용한다. 신원 확인을 시작한 시각에 로컬 저장소 조회, Discovery 응답 대기, 이력 검증에 소요된 단조 시계 경과 시간을 더해 Witness를 조회한다. 클라이언트는 정족수 응답 대기와 서명 검증 시간도 반영한다. 신원 키를 반환할 때도 만료 시각 이상이면 거부한다. 지연만큼 서명된 기한을 연장하지 않는다. 평문 복사본의 최종 게시 전에는 OwnerSubject 이력을 새로 확인하고, 로컬 게시 잠금 아래 동일한 head인지와 관측 시각 이상·만료 시각 미만인지 다시 검사한다. 확인된 만료 시각이 없으면 게시하지 않는다. 이 검사는 관측되지 않은 원격 변경까지 배제하지 않는다.

각 witness는 subject별 checkpoint를 durable하게 저장한다. 전진은 이미 저장된 `(sequence, head)`의 직계 successor일 때만 허용한다. 같은 predecessor에 서로 다른 유효 successor가 관측되거나 quorum receipt가 충돌하면 subject를 동결하고 운영자 해결 전 권한을 부여하지 않는다. checkpoint 응답은 witness의 현재 저장 head를 증명하며, Discovery가 제공한 history도 그 정확한 head까지 검증되어야 한다.

Global Identity history의 unresolved fork는 동결 상태로 유지한다. recovery root가 완전한 retained fork evidence에 대해 유효한 `fork_resolve`를 서명하거나, 충돌한 두 유효 resolution 결정의 정확한 hash와 branch heads를 결속한 `fork_resolution_resolve`를 서명한 뒤에만 `HistoryRegistry`가 선택된 history를 해제한다. Witness는 이 서명 검증을 우회하지 않고 해당 resolved history를 import한 다음 정확한 선택 head로 checkpoint를 재개한다. `ForkCount`는 보존된 fork 증거 수이므로 0일 필요는 없지만 `Frozen`은 반드시 false여야 한다. OwnerSubject fork resolution은 별도 프로토콜로 정의되지 않았으므로 OwnerSubject의 fork evidence는 계속 fail-closed다.

## 게시와 인가

- Global Identity 및 OwnerSubject의 권한 변경 이력은 유효한 서명 체인 검증 후 witness quorum에 기록되어야 외부 authority 변경으로 확정된다. 부분 게시 상태는 pending으로 남기며 로컬 녹화는 계속 허용한다.
- 모든 원격 권한 판정과 외부 관리 명령은 nonce-bound witness quorum을 새로 조회하고, 최신 Discovery history가 동일한 checkpoint head에 도달했는지 확인한다. 마지막 성공 결과를 freshness lease처럼 재사용하지 않는다.
- Global Identity checkpoint만으로 OwnerSubject의 폐기 이력을 대체할 수 없다. 두 종류 모두 각각 witness를 거친다.
- Identity 또는 OwnerSubject 상태가 없거나, witness가 구성되지 않았거나, witness quorum·Discovery·history 검증이 실패하면 원격 authority는 거부한다. 이 실패는 로컬 capture와 canonical archive 쓰기를 중단시키지 않는다.

## 최초 등록과 RC12 전환

신규 Global Identity는 genesis event를 witness에 먼저 등록한 뒤 후속 event를 추가한다. witness가 처음 본 subject에 임의의 높은 sequence history를 자동 기준점으로 받아들이지 않는다. 기존 설치의 Global Identity/OwnerSubject 이력은 일반 `ImportHistory`만으로 witness trust를 얻을 수 없다. 소유자는 제품 UI에서 정확한 현재 공개 history와 head를 내보내고 브라우저에서 오프라인 recovery root로 전환 문서에 서명한다. 이 과정에서 recovery private key는 Recorder나 witness에 전송되지 않는다. 전환식에서는 하나의 동일한 서명 문서를 모든 witness 운영자에게 out-of-band로 배포해야 한다. 각 witness의 설치 운영자는 해당 witness 호스트에서 로컬 전용 `identity-witness approve-transition --transition-file ...` 명령을 실행해 subject kind/ID, sequence, head, history digest와 발급 시각을 확인하고 정확한 확인 문구를 입력해야 한다. 서로 다른 유효한 anchor를 각각 승인하면 witness 간 fork를 만들 수 있으므로 대체 문서를 섞어서는 안 된다. 발급 시각은 미래 시각 여부만 검증하며 최대 유효기간을 강제하지 않는다. 운영자는 현재 history를 확인한 직후 문서를 생성·서명하고 오래된 문서는 승인하지 않아야 한다. HTTP 승인 endpoint는 없다. OwnerSubject 전환은 그 controller Global Identity가 해당 witness에 먼저 등록된 뒤에만 승인할 수 있다. 승인은 0600 durable 기록으로 남고 정확히 같은 문서의 재실행만 멱등적으로 허용한다. 다른 머리값, fork, 손상된 기록은 거부된다. 이 전환은 승인한 정확한 head를 이후 witness freshness의 시작점으로 삼지만, witness 도입 전에 발생했을 수 있는 유실된 후속 이력이 없었다는 사실은 소급 증명하지 않는다. 이 제한과 승인 정보는 migration evidence에 남겨야 하며, 모호한 상태는 fail-closed다. 동일 문서를 사용한 다중 witness 승인 의식은 아직 독립 운영자 환경에서 acceptance 검증되지 않았다.

Witness checkpoint 저장소의 백업·복구는 보안 신뢰 경계다. 모든 witness state가 과거 백업으로 복원되면 freshness 보장이 약해질 수 있으므로, 복원 뒤 independent witness quorum을 통한 교차 확인 및 명시적 재등록 절차가 필요하다. 단순히 HTTPS 인증서나 DNS 이름이 다르다는 이유만으로 독립성을 가정하지 않는다.

## 현재 증거와 미완료

`internal/identitywitness`는 strict receipt profile, key pinning, 명시 quorum, HTTPS endpoint 조회, history 게시 및 nonce-bound receipt 검증을 제공한다. Global Identity resolver, OwnerSubject 동기화·인가, peer/replica/tombstone 경로는 client를 요구하도록 변경됐다. `cmd/identity-witness`는 TLS 전용 standalone daemon, 0600 서명키 검증, 오프라인 Ed25519 키 생성, 제한된 HTTP server 및 복구 키 서명 문서의 로컬 운영자 승인 명령을 제공한다. `internal/witnessservice`는 genesis-only Identity 최초 등록, OwnerSubject subject-create 최초 등록, 검증된 history 전진, fork 동결, strict/bounded HTTP 요청, 재시작 후 store에서 checkpoint 재도출 및 pending→committed legacy-transition approval 복구를 제공한다. Server mutation은 Discovery와 witness quorum 게시를 모두 요구하며 미완료 상태를 표시한다. 일반/race 단위 테스트, 세 개의 별도 HTTPS witness service를 이용한 same-host quorum 통합 및 macOS Chrome 교차 신원 playback E2E는 로컬에서 확인했지만, 실제 독립 witness 운영자 세 곳, 서로 다른 네트워크의 Recorder, 운영 HTTPS endpoint 및 out-of-band trust 설정, 외부 quorum acceptance는 검증하지 않았다. 따라서 freshness는 실제 분산 운영에서 입증되지 않았고 M2/M6는 계속 **PARTIAL / NOT ACCEPTANCE VERIFIED**다.

## Witness 백업과 재가입 전 대조

1. 해당 Witness만 외부 요청에서 격리하고 프로세스를 정지한다. 별도 관리 경로로 기존 `IR_WITNESS_DATA_DIR`, `IR_WITNESS_SIGNING_KEY`(0600 파일 경로)를 지정한다. `identity-witness backup-inventory`의 종료 코드가 0이면 출력한 64자리 SHA-256을 백업과 **별도의 신뢰 가능한 위치**에 보존한다. 같은 정지 시점의 전체 디렉터리와 기존 키를 보호해 백업한다. 키 파일과 원본 이력의 무결성도 별도로 관리한다.
2. 복구 시 외부 요청을 받지 않는 위치에 전체 상태를 복원한다. 원래 운영자가 고정한 전체 HTTPS endpoint·공개키·threshold 설정을 `IR_IDENTITY_WITNESS_CONFIG`에 제공한다. 복원된 데이터에서 기준 해시를 다시 만들거나 신뢰 설정을 받아들이지 않는다.
3. `identity-witness verify-restore --expected-inventory "$BACKUP_INVENTORY"`를 실행한다. 이 명령은 백업한 Witness ID, 신원 및 OwnerSubject별 sequence·head·fork 수, 기존 전환 승인 기록을 대조한다. 자기 endpoint를 빼고도 **기존 threshold**를 만족해야 한다. 예를 들어 2-of-3이면 나머지 두 곳이 모두 필요하다. 각 head에 새 nonce를 쓰며 확인 도중 로컬 목록이 바뀌거나 가장 이른 영수증이 만료되면 실패한다. CLI 제한은 1분이다.
4. 실패하면 격리를 유지한다. 비어 있거나 동결된 상태, 승인 누락, 더 최신인 원격 이력, 충돌, 정족수 부족을 자동으로 해제하지 않는다. 최신의 검증 가능한 백업 및 독립된 신뢰 기준을 확보하고 다시 대조한다. 성공 후에도 운영자가 별도로 기존 키와 endpoint를 확인해 재가입시킨다. 어느 명령도 전환 승인이나 이력 게시, 서버 시작을 수행하지 않는다.

대조는 백업 시점의 알려진 주체에 한정된다. 이후 새로 생긴 주체, 전체 이력 파일의 바이트 동일성, 모든 운영자가 함께 과거로 복구된 경우의 전역 최신성, 검증 이후의 변경까지 보증하지 않는다. 서비스 시작 시 복원 여부를 자동 판정하지 않으므로 격리와 재가입 통제는 운영 절차에 포함한다.
