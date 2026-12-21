# Replica Lease / Tombstone v1 (M7 진행 중)

이 문서는 `internal/lease`의 현재 durable state machine 계약이다. 계약을 실제 peer API, encrypted archive catalog, transfer transport에 연결하고 서로 다른 노드에서 acceptance하기 전에는 M7 완료로 보지 않는다.

## 보안 경계

- Lease는 지정한 provider가 특정 ciphertext object 집합의 제한된 기간 보관을 수락했다는 증거다. 보관의 미래 지속성이나 peer의 정직성을 증명하지 않는다.
- lease offer와 tombstone에는 최신 OwnerSubject capability 확인이 필요하다. `DurableAuthority`는 서명만 유효한 임의 grant가 아니라, 현재 unfrozen authority log에 저장된 정확한 chain만 허용한다.
- key resolver는 Discovery 주소를 신뢰하지 않고 검증된 신원 이력에서 서명 키를 찾아야 한다. Discovery와 TURN은 transport 후보만 제공한다.
- Provider는 암호문만 받고 plaintext DEK는 받지 않는다. Replica readback은 ciphertext의 선언된 길이와 SHA-256을 다시 검증한다.
- 원격 provider의 `deleted` 보고는 서명된 관측값이다. 원격 파일 삭제의 증명으로 취급하지 않는다. 응답이 없거나 기한을 넘기면 `unconfirmed`로 분류한다.
- Tombstone fork가 같은 archive/deletion epoch에서 검증되면 어느 쪽도 선택하지 않고 해당 archive의 복제 작업을 동결한다.

OwnerSubject별 보존 목표는 [Authority v1](PROTOCOL_AUTHORITY_V1.ko.md)의 owner-signed `replication_policy_set` event로 저장한다. Control Plane은 maintenance pass마다 sealed snapshot의 현재 상태를 평가하고, source와 후보 Provider 양쪽의 현재 `archive.replicate` capability 및 연결 상태를 검증한 뒤 replica 수, OwnerSubject 용량, 유예 시간과 재배치 설정에 따라 최대 2개의 signed Offer를 만든다. scheduler는 이미 준비된 local DEK와 Owner recovery envelope만 재사용하며 첫 키/envelope를 만들지 않는다. Provider의 명시적 저장 동의와 encrypted lease 수락 경계는 별도로 유지한다.

## Canonicalization과 서명

모든 signed payload는 `identityprotocol.Canonicalize`로 정규화하며 wire 정수는 10진 문자열로 표현한다. 시간은 소수점이 없는 UTC RFC3339 (`YYYY-MM-DDTHH:MM:SSZ`)다. 서명은 Ed25519와 operation별 domain separator를 사용한다.

| Evidence | Domain |
|---|---|
| Offer | `IR/replica-lease/v1/offer\0` |
| Provider acceptance | `IR/replica-lease/v1/accept\0` |
| Durable object checkpoint | `IR/replica-lease/v1/checkpoint\0` |
| Renewal request/provider receipt | `IR/replica-lease/v1/renew\0` |
| Owner tombstone | `IR/archive-tombstone/v1/sign\0` |
| Provider deletion report | `IR/replica-lease/v1/deletion-report\0` |

주요 ID와 hash는 archive `arc_…`, snapshot `snap_<64 lowercase hex>`, lease `rl_…`, object `ob_…`, OwnerSubject `os_…`, node `nd_…`, SHA-256 `sha256:<64 lowercase hex>` 형식이다. Object ID는 중복 없이 정렬하고, 예약 크기는 모든 ciphertext size의 합과 정확히 일치해야 한다. Lease 최대 기간은 90일, 단일 ciphertext object 검증 상한은 2 GiB다.

Offer에는 `key_epoch`, `plaintext_manifest_hash`, `replica_manifest_hash`가 모두 포함된다. `key_epoch`는 공개 ReplicaManifest 및 복구 키 envelope의 동일 epoch와 반드시 일치한다. 첫 hash는 immutable snapshot의 `content_hash`와 같아야 한다. 둘째 값은 `IR/replica-manifest/v1\0 || JCS(ReplicaManifestHashView)`의 SHA-256이며, 공개 coordinate-to-ciphertext mapping을 Node 서명에 결합한다. HashView는 manifest의 공개 필드와 객체 순서를 보존하되 coordinate 정수는 10진 문자열로 표현한다. Provider는 mapping을 독립 snapshot 및 Offer와 대조하고, offer의 ciphertext object set 외 데이터를 수락하지 않는다.

## 상태 전이

```text
offered → accepted → transferring → verifying → active → renewing → active
   │          │             │            │         ├→ expired
   ├→ expired └─────────────┴────────────┴→ failed
   └→ failed

Owner tombstone: 진행 중 lease → terminating → deleted (provider report)
                                             └→ unconfirmed (report 또는 24h timeout)
```

- 각 전이는 lock 안에서 revision을 증가시키며, 새 전체 상태는 mode `0600` 임시 파일을 fsync한 뒤 원자 rename하고 디렉터리를 fsync해 커밋한다. 상태 디렉터리는 mode `0700`이어야 한다. 손상되거나 알 수 없는 schema는 fail closed한다.
- 각 객체는 Provider가 서명한 단조 증가 durable offset checkpoint를 남긴다. restart 후 마지막 확인 offset부터 이어갈 수 있다. Offset rollback은 거부하며, 여러 fsync가 같은 초에 끝나도 offset 증가가 유효하면 같은 초의 checkpoint를 허용한다.
- 모든 ciphertext를 readback해 size/hash가 일치해야 `verifying → active`로 전이한다. Tombstone이 readback 중 도착하면 revision 재검사로 활성화를 막는다.
- Lease 만료는 그 복제 lease의 보관 책임 종료이며 local archive 삭제나 remote object 삭제를 수행하지 않는다.
- Tombstone은 `archive_id`, 단조 증가 `deletion_epoch`, `previous_head`, 고정 reason code, 발급 시각, capability evidence hash를 서명한다. 새로운 offer를 막고 진행 중 책임을 종료 요청 상태로 바꾼다. 로컬 원본 archive는 이 state machine이 삭제하지 않는다.

Authenticated Peer API의 `replica.tombstone` 명령은 비어 있는 `snapshot_id`와 archive-wide `archive.replicate` capability로 서명된 tombstone을 수신 Node의 durable Lease Store로 전달한다. 수신 Store가 archive-delete capability, signer history, signature, epoch와 fork를 다시 검증하고 같은 이벤트 재전달은 idempotent하다. 저장된 tombstone이 확인되면 provider는 replication lock 아래 저장 경로를 재검사하고 해당 archive의 키 자료, snapshot metadata, 전송 임시 파일을 제거한다. 다른 bundle이나 보호 대상 lease가 참조하는 암호문은 보존한다. 이전 키 세대의 객체는 현재 lease에 없을 수 있으므로 대상 bundle을 재시도용 색인으로 유지하고, 암호문 삭제를 디렉터리에 동기화한 뒤에만 bundle을 제거한다. 동일 tombstone 재시도로 중단된 정리를 재개한다. Provider는 tombstone hash를 포함한 Node 서명 report를 반환하며 source Lease Store가 signature와 현재 tombstone hash를 원자 검증해 상태를 갱신한다. 이 보고는 provider 관찰이며 secure overwrite 증명이 아니다. source의 canonical archive는 변경하지 않는다. Control maintenance loop는 durable lease가 가리키는 provider에 저장된 tombstone을 재전달하며, cross-identity provider는 verified registry의 후보 projection과 매 pass의 최신 연합 identity resolution을 통해 유일하게 확인된 경우에만 연결한다. stale/revoked/ambiguous identity나 malformed reference index는 fail-closed pending으로 남긴다. Offer scheduling은 bounded maintenance path로 구현됐지만, 독립 네트워크 acceptance는 아직 검증되지 않았다.

## 수신 동의의 확정 시점

- 목록 조회와 제안 저장은 용량을 예약하지 않는다. 목록에서 고른 제안은 로컬 HTTP 요청의 `expected_offer`에 해시, 계약·소유자·아카이브·Snapshot ID, 키 세대, 만료 시점, 용량, 객체 수를 포함한다. 수신자는 페이지를 모두 조립한 뒤 해시를 다시 계산하고, 재시도 시에도 저장된 제안과 이 값을 대조한다. 직접 ID를 입력하는 경우에는 사전 목록과의 대조가 없다. 두 경로 모두 서명자와 인증한 상대 Node가 일치해야 한다.
- 최초 동의는 수신자의 `offered → accepted` 원자 저장에서 확정된다. 그 전에는 영수증을 상대에게 전송하지 않는다. Lease 잠금, OwnerSubject 잠금, 로컬 Global Identity 잠금, 로컬 인증 잠금 순서로 진입한다. 원본과 수신 Node의 정확한 `archive.replicate` 체인, witness 관측 유효기간, 수신 Node의 위임과 신원 head, 현재 세션의 `recording.export`를 검사한다. 원격 조회는 로컬 인증 잠금 밖에서 수행한다. 독립된 원격 변경의 즉시 관측을 보장하지 않는다.
- 동의 확정 전에 로그아웃하거나 권한이 사라지면 새 예약을 거부한다. 이후에는 유효한 동의 영수증에 근거해 전송을 재개할 수 있다. 자동 재시도는 영수증이 없는 제안을 대신 수락할 수 없다. 이 구분은 peer 서명 형식이나 전송 프로토콜을 변경하지 않는다.

## 구현 및 검증 경계

현재 package에는 durable lease store, provider acceptance/checkpoint 서명 확인, restart 가능한 progress, ciphertext readback, expiry, tombstone chain/fork freeze, deletion report와 concurrent duplicate offer 검증이 있다. `DurableAuthority`는 현재 signed grant chain의 OwnerSubject log membership과 scope를 확인한다. `internal/replication`은 Node Key가 서명하는 offset receipt를 받은 뒤 fsync한 ciphertext chunk의 provider-side 재개 저장을 지원하고, 정확한 mapping hash 및 현재 transferring lease를 확인하며 tombstone/expiry를 체크포인트 전후에 재검사한다. 재시작 후에는 uncheckpointed tail을 checkpoint offset으로 잘라내고, 완료 후 전체 객체를 readback한 다음 private coordinate binding과 검증된 immutable snapshot descriptor를 원자 저장한다. Peer API는 source durable store의 Offer를 지정 provider에게 bounded page로 전달하고, provider durable store에서 재검증·수락한 Node-Key 서명 acceptance를 source store에 전달한다. Owner-authorized renewal request와 provider-signed renewal receipt도 authenticated peer command로 전달하며, durable pending 상태 및 정확한 completed-receipt replay를 보존한다. 로컬 Pion 통합 테스트는 offer/acceptance/renewal 전파를 durable provider lease, peer manifest/range transfer, provider signed checkpoint 및 full readback/active lease와 연결한다. readback은 provider가 `replica.verify` 명령을 보내면 source가 기존 offer의 source-audience capability로 provider 저장 ciphertext를 bounded range 단위로 읽어 hash를 확인하는 peer protocol 경로다. 이 명령은 고정된 `archive.replicate` archive/snapshot/lease scope, 인증된 peer session 및 현재 authority 검사에 묶이며, 수신측 lease가 이미 active인 경우 동일 offer hash의 완료 receipt만 idempotently 확인한다. Pion 시험은 이 경로를 호출하지만 authority/federation 최신성 resolver는 fixture다. HTTPS 전용 `POST /api/replica-leases/{leaseID}/verify` 경로도 남아 있으며 source-side 수동 확인에 사용한다. 명시적 HTTPS `POST /api/replica-imports`는 provider-side acceptance, restartable import, source `replica.verify` readback을 순서대로 수행한다. Control maintenance loop는 로컬에서 이미 수락된 `accepted`, `transferring`, `verifying` lease와 source readback 확인이 아직 기록되지 않은 `active` lease를 시작 시와 이후 주기적으로 최대 2건씩 재개한다. 이 경로는 OwnerSubject controller의 현재 연합 신원 이력에서 source Node 위임을 확인하고, source identity를 peer session scope에 보존한다. Lease 서명 검증은 로컬 history와 검증된 공개 identity registry history를 사용하며, 현재 권한 검사는 별도로 매 pass에서 다시 확인한다. `active` lease의 source 확인 성공은 프로세스 내에서만 기억하므로 재시작 뒤 한 번 더 안전하게 확인하며, 확인된 lease를 매 pass마다 다시 읽지는 않는다. Tombstone 전달도 현재 durable lease의 provider를 찾고, 해당 Node가 local 또는 fresh cross-identity history에서 유일하게 현재 위임된 경우에만 peer scope를 구성한다. 만료와 tombstone을 다시 확인하고 수동 HTTP import와 lease별 process lock을 공유한다. offer를 자동 수락하지 않으며 durable checkpoint로 전송을 이어간다. UI는 source가 복사해 전달한 Offer 식별자로 최초 수락·가져오기를 명시적으로 시작한다. OwnerSubject controller의 signed 복제 보존 목표는 현재 bounded scheduler가 이미 준비된 sealed snapshot에 대한 Offer 생성과 provider 선택에 적용한다. source와 대상 provider 각각의 현재 capability 및 fresh identity history를 확인하고, 회차당 최대 2개만 생성하며 Provider acceptance는 자동화하지 않는다. 최초 key/recovery envelope 준비, 자동 acceptance·transfer orchestration과 전체 product coordinator, 서로 독립된 노드/네트워크 운영 검증은 남아 있다.

최근 실패 경계 회귀시험은 실제 durable Lease Store·Node Key·replica Store를 다시 열어, 부분 ciphertext chunk 뒤 source stream 오류가 발생해도 미확정 tail을 자르고 checkpoint 0부터 안전하게 재시도할 수 있음을 확인한다. 신뢰되지 않은 Node Key checkpoint는 lease progress를 바꾸지 않고, 잘못된 tombstone receipt hash도 peer client가 거부한다. 이미 검증된 digest-bound object의 후속 lease 재사용은 source를 다시 읽지 않는 것을 확인하며, 새 lease가 현재 권한 검사를 통과하고 전체 암호문이 선언된 digest와 일치하면 mode 0600 일반 파일로 확인된 손상 객체만 검증된 staging 이후 원자 교체한다. symlink·special file·권한 불일치·inode 변경은 계속 fail-closed된다. Control Plane source maintenance는 현재 유효한 만료시각을 가진 연결 Provider의 active outbound lease 중 bounded round-robin으로 성공 확인 기준 24시간 간격, 회차당 한 lease의 ciphertext 전체를 source-side range readback한다. 완전한 digest mismatch는 전체 readback을 한 번 더 수행하지만 range별로 파일이 다시 열리므로 원자 교체 경합을 제거하거나 동일 inode를 증명하지 않는다. 두 번의 완전한 불일치는 손상 의심을 기록하는 운영 신호이며 Provider 악의나 물리적 손상에 대한 독립 증명이 아니다. network·authorization·partial-read 오류는 손상 증거가 아니므로 lease를 변경하지 않고, 성공 확인보다 짧은 재시도 간격을 사용한다. 실패 의심이 기록되면 configured relocation grace 이후 Offer scheduler는 해당 Provider를 같은 Snapshot 후보에서 제외하고 다른 현재 권한 Provider를 찾는다. 새 Provider는 계속 명시적으로 수락해야 하며 기존 Provider의 파일·reservation은 Owner tombstone 없이 삭제하거나 해제하지 않는다. scrub 성공/시도 cache는 process-local이므로 재시작은 확인을 앞당길 수 있다. 로컬 Provider capacity 한도는 별도 system setting으로 durable하게 저장되며, 현재 Node ID가 Provider인 수신 lease만 명시적 acceptance와 같은 mutation에서 예약한다. 같은 store의 outbound lease는 다른 Node에 저장되므로 로컬 용량을 소모하지 않는다. 수락된 예약은 검증된 deletion report 뒤에만 해제한다. 수락 없이 제안에서 곧바로 만료 또는 삭제 승인으로 종료된 경우에는 예약 자체가 없다. Control Plane은 신규 수락 시 동일 Lease 잠금 아래 현재 Node의 미완료 전송 잔량과 신규 제안 크기의 합을 staging 파일시스템의 가용 블록과 비교한다. 측정 실패나 부족 시 수락을 거부하며, 기존 수락의 정확한 재전송은 재예약하지 않는다. 이는 외부 쓰기·NFS quota를 차단하는 물리 예약이 아니므로 각 chunk의 공간 검사 및 write·fsync 검증도 유지한다. 이 기능은 deterministic unit/integration 시험이며 staging write의 ENOSPC fault-injection은 포함하지만 실제 filesystem quota/full-disk, NFS/WAN partition 또는 독립 two-node chaos 시험은 아니다.

아직 완료되지 않은 작업:

- Control Plane의 bounded background pass는 sealed snapshot, 이미 준비된 암호화 manifest/Owner recovery envelope, 최신 OwnerSubject 복제 정책과 현재 capability를 확인해 연결·인가된 Provider 후보에 signed Offer를 생성한다. Provider의 명시적 저장 동의는 자동화하지 않으며, 수락된 Lease만 transfer reconciler가 재개·전송한다. 따라서 첫 snapshot encryption/recovery-key preparation을 제품 UI의 명시적 사용자 절차 없이 시작하거나, Provider consent를 대체하는 end-to-end 자동 enrollment은 미완료다. 현재 회귀시험은 `TestReplicaOfferReconcilerCreatesBoundedOwnerAuthorizedOffersAndIsIdempotent` 및 `TestReplicaTransferReconcilerResumesOnlyExplicitlyAcceptedLiveLeases`이며, 실제 독립 Node 수렴은 아래 acceptance gate에 남는다.
- 서로 독립적인 실제 Node와 Discovery 환경에서 offer/accept/checkpoint/renewal/tombstone 전달 시 최신성·폐기·fork 반영을 end-to-end 검증하는 acceptance.
- NFS/WAN partition, malicious provider receipt, node restart, quota/storage-full을 포함한 독립 Linux two-node chaos 시험.
- 로컬 content-addressed digest dedup과 설정 가능한 Provider lease-capacity 예약/반납 회귀시험은 추가됐다. 동일 호스트의 인증된 Pion 채널에서 3회 갱신한 복제본의 암호문을 손상시켜 전체 읽기 두 번과 실패 상태 재개를 확인했다. 별도 Control Plane 시험은 유예 만료 후 인가된 대체 Provider에 새 Offer만 한 번 발행하는지 확인한다. 같은 프로세스의 Pion 시험은 공통 배치 함수로 손상 노드를 제외하고 대체 노드의 용량 거절, 명시적 수락, 암호문 전송과 역방향 검증, 두 노드의 삭제 보고까지 연결한다. 독립적으로 운영되는 노드의 자동 재배치, WAN/NFS·실제 quota/full-disk 복구는 미검증이다.
- 권한 폐기와 fork 최신성 정책이 기존 lease 및 원격 key envelope에 미치는 효과를 end-to-end로 검증.

따라서 이 계약은 M7 구현의 기반이며, full distributed replication을 제공하거나 v0.2.0 릴리스 게이트를 통과했다는 뜻은 아니다.

### 활성 계약 재검증 및 제공자 암호문 복구

수신 프로세스를 재시작하면 메모리의 원본 확인 기록이 사라진다. 같은 계약을 다시 검증할 때는 전송 상태로 되돌리지 않는다. 기존 Offer hash와 서명된 수락 기록이 모두 일치해야 하며, 이미 활성화된 수신 계약의 재검증에서만 원본의 active 체크포인트 응답을 허용한다. 원본은 최종 서명 체크포인트와 정확히 같은 입력만 받아들인다. 만료 시각은 양측이 확정한 마지막 갱신으로 계산한다. 미완료 갱신은 기한을 연장하지 않는다.

활성 계약의 로컬 암호문이 손상되면 재검증은 실패한다. 같은 노드에 복구를 요청하려면 원본의 계정 보안에서 봉인된 녹화와 제공자를 선택하고 해당 키 세대의 **손상 복구용 새 Offer 만들기**를 사용한다. 기존 계약과 동일한 Snapshot·OwnerSubject·Grant·제공자 범위에서 별도 Lease ID를 발급하며 브라우저가 키를 다시 보내지 않는다. 기존 계약이 종료되기 전에는 두 계약 모두 용량 예약에 반영된다. 수신자가 새 Offer를 확인하고 명시적으로 수락해야 전송이 시작된다. 손상된 개인용 일반 파일만 새 데이터 전체의 해시 검증 후 교체하며 기존 계약의 체크포인트를 변경하지 않는다. 이 절차는 이미 실패한 계약을 되살리거나 다른 노드에 자동으로 저장을 승인하지 않는다.

### Provider 갱신 전 가용성 점검

Provider는 원본 노드와 현재 계약의 연결을 확인한 뒤 로컬 Snapshot과 해당 키 세대의 Bundle에서 공개 복제 Manifest를 다시 구성한다. 현재 Owner 이력에서 서명 검증 키와 복구 수신 공개키를 얻어 로컬 복구 봉투의 서명, 수신자 ID 및 공개키 해시, Archive ID와 키 세대를 확인한다. 갱신 중 원본에서 봉투를 대신 가져오지 않는다. 서명된 Offer의 Manifest 해시와 객체 집합이 일치하고 모든 암호문 파일을 예상 크기와 비공개 권한으로 열 수 있어야 갱신 요청을 영속화하고 수락 서명을 시도한다. 재시작 후 미확정 요청 재전송에도 같은 조건이 적용된다. 실패하면 기존 미확정 요청을 보존한다. 이 검사는 해당 시점의 로컬 가용성만 확인한다. 동일 크기 데이터 변조 판정은 원본 노드의 독립적인 전체 읽기와 재확인이 담당한다. 일시적인 파일 접근 실패만으로 손상을 확정하거나 삭제하지 않는다.

### 수락 전 종료된 제안

제안에서 바로 만료 또는 tombstone 거부로 끝난 이력은 저장 공간을 예약하지 않았다. 수락·진행 증거가 없는 직접 종료인지 확인한 경우 Provider는 삭제 보고를 만들지 않고, 송신 측도 해당 제안에 대한 삭제 보고를 요구하지 않는다. tombstone 전달 확인은 별도로 필요하다. 수락한 복제본은 만료만으로 공간을 반환하지 않는다. 수락이 없는 제안에 대한 삭제 보고는 영속화 전에 거부한다.

Provider가 수락을 기록한 뒤 응답이 유실되면 양쪽의 수락 이력이 다를 수 있다. 원본 노드에서는 수락 전 종료가 확실한 제안에 대해서만 Provider 서명, 제안 해시, 대상, tombstone과 보고 시각이 유효한 삭제 보고를 전달 확인에 사용할 수 있다. 이때 원본 노드는 수락을 추정하거나 삭제 보고를 해당 제안에 저장하지 않는다. 다른 수락된 계약의 삭제 보고는 여전히 필요하다. 전달 확인은 물리적 삭제를 증명하지 않는다.

갱신 검사가 실패한 뒤, 로컬 복구 봉투 파일이 없는 경우에만 별도 복구를 시도한다. 기존 계약의 원본 노드에 현재 위임으로 암호화된 봉투를 요청하고 수신 후 Owner 키를 다시 확인한다. 동일한 서명 Offer, 계약 revision과 상태, 확정된 유효 기한, Tombstone 부재를 확인한 뒤 기존 Bundle에 맞는 봉투만 원자적으로 보존한다. 갱신 대기 상태에서도 일반 전송을 재개하거나 체크포인트를 바꾸지 않는다. 복구가 성공해도 해당 갱신 시도는 실패로 남고 다음 회차에 가용성 검사부터 다시 시작한다. 서명 손상이나 권한 오류가 있는 파일은 자동으로 덮어쓰거나 삭제하지 않는다.

### 키 교체와 계약 확정

원본 노드는 최초 역방향 읽기 검증 완료, 갱신 요청 기록, 새 영수증 확정 시 서명된 Offer의 키 세대가 현재 Snapshot의 최신 세대인지 다시 확인한다. 네트워크 조회 후 암호문 저장소, 계약, 권한 순으로 잠그고 계약 기록이 끝날 때까지 키 교체와 직렬화한다. 먼저 교체됐다면 계약을 활성화하거나 연장하지 않는다. 원본의 유효한 최신 세대나 로컬 노드 역할을 확인할 수 없는 경우에도 새 기간을 확정하지 않는다.

Provider는 원본의 키 저장소에 접근하지 않는다. 이미 확정한 동일 영수증의 재전송은 현재 권한, 삭제 상태, 유효 기간과 계약 버전을 다시 확인한 뒤 기존 결과만 반환할 수 있다. 이 응답으로 새 기간을 부여하지 않는다.

### 만료 처리 전 재시도

계약 만료를 기록하는 주기적 작업과 별도로, 수락·전송·역방향 검증의 재시도는 마지막으로 **확정된** 기한 직전까지만 허용한다. 원본은 저장 상태가 아직 active여도 기한이 지난 뒤에는 활성 영수증을 재전송하지 않는다. 수신 노드는 원본의 검증 응답을 받은 뒤 자체 계약을 다시 읽어 만료·삭제·상태 변경을 확인한다. 양쪽의 시간 판정은 각각 로컬 시계를 따른다. 갱신 대기 중에는 복구를 위해 공간과 서명 요청을 보존하되, 요청만으로 전송 기한을 연장하지 않는다.
