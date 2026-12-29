# 배포와 운영

이 문서는 공식 Docker 설치 경로를 설명합니다. 새 설치에서 사용자가 지정할 애플리케이션 정보는 recording archive를 저장할 host의 절대 경로뿐입니다.

## 지원 환경과 준비 사항

Application image는 Linux `amd64` 또는 `arm64`로 실행됩니다. 지원 대상은 Linux, macOS의 Docker Desktop 로컬 Linux engine, Docker 통합이 설정된 WSL2입니다. Installer에는 Docker Engine, Docker Compose v2.20 이상, Git, Python 3.9 이상이 필요합니다. Recording 경로가 같은 host의 경로여야 하므로 원격 Docker context는 거부합니다.

Docker daemon은 checkout source를 읽고 recording 경로에 접근할 수 있어야 합니다. Docker Desktop에서는 두 경로를 Docker Desktop에 공유하세요. 현재 공식 Docker image는 배포되지 않으므로 Installer가 공식 source를 로컬에서 빌드합니다.

## 새 설치

공식 repository를 checkout한 뒤 실행합니다.

```sh
git clone https://github.com/integrated-recorder/core.git
cd core
./scripts/install.sh --recordings-dir /absolute/path/to/recordings
```

Installer는 `integrated-recorder/core`의 공개 GitHub release metadata를 읽습니다. 공개 stable release가 있으면 최신 stable을 고르고, 없을 때만 가장 최근에 공개된 prerelease를 선택합니다. Draft는 제외합니다. 선택한 tag를 commit SHA로 확인하고 release manifest identity와 필수 role artifact를 검사한 뒤 exact tag를 fetch합니다. Git이 해당 tag를 같은 SHA로 해석하는지 확인하고 detached source에서만 image를 빌드합니다. Prerelease를 선택하면 그 사실을 출력합니다. 버전을 고정하려면 `--version v0.1.0-rc.8`을 지정하세요.

Docker build에는 `VERSION`, `COMMIT`, `BUILD_TIME`, `RELEASE_CHANNEL`이 전달됩니다. `BUILD_TIME`은 official release workflow와 동일한 Git `%cI` committer timestamp입니다. Installer는 image label과 실제 Runtime Host 및 Control Plane의 build-info 문자열을 확인하고, Recorder Engine·HLS adapter·storage provider가 image에 있는지도 검사합니다. 시작 후에는 Host가 보고하는 version/channel, 인증 상태, health endpoint와 setup page도 검사합니다. 로컬 build executable이 signed Linux release binary와 바이트 단위로 같다고 주장하지 않습니다. Docker source build에서 signed executable manifest signature를 독립 검증하지 않습니다.

## 배포 경로와 영속 데이터

Installer는 private deployment metadata와 Compose 파일을 운영체제별 사용자 application-data 디렉터리에 기록합니다.

| Host | 기본 설치 디렉터리 |
| --- | --- |
| Linux / WSL2 | `${XDG_DATA_HOME:-$HOME/.local/share}/integrated-recorder` |
| macOS | `$HOME/Library/Application Support/Integrated Recorder` |

`deployment.json`에는 선택한 tag, commit, build time, channel, architecture, host port, source checkout과 archive 경로가 저장됩니다. 중단된 설치를 안전하게 재개하기 위한 pending record도 사용합니다. Exact release source는 `source/<commit>/`에 cache되며 build 전에 변경 여부를 검사합니다.

Compose는 `integrated-recorder`라는 독립 project와 `integrated-recorder_application-state` named volume을 사용하며 이 volume을 `/data`에 mount합니다. `/data`에는 application config, 인증과 session, Runtime Host owner/generation state, plugin catalog와 artifact, storage-provider metadata, 복구 조정 상태 등 durable application state가 저장됩니다. 단순 cache가 아니며 삭제하면 안 됩니다.

Compose는 사용자가 지정한 호스트 디렉터리를 `/data/recordings`에 바인드 마운트합니다. TURN을 설정하면 공유 비밀 파일도 `/run/secrets/ir-peer-turn-secret`에 읽기 전용으로 마운트합니다. 이 nested bind mount는 parent `/data` named volume 내부에서 overlay되어 media가 Docker application-state volume에 조용히 저장되지 않습니다. Compose는 host path 자동 생성을 끈 long bind 형식을 사용하고, Installer는 service 시작 전에 실제 경로를 검사합니다. 기존 archive 파일을 복사하거나 이동하지 않습니다.

## 소유권과 NFS/POSIX 저장소

Production container는 UID:GID `10001:10001`로 실행됩니다. Application은 전용 archive root를 `0700`으로 만들고 내부에 private archive object를 작성합니다. Installer는 UID:GID 10001로 일회성 파일을 생성·읽기·rename·삭제하고 `chmod`도 검사합니다. Probe 파일은 종료 전에 제거합니다.

새로 만들었거나 비어 있는 전용 archive directory가 쓰기 불가하면 Installer가 짧게 실행되는 container로 그 directory 하나만 `10001:10001` 소유로 바꿀 수 있습니다. 재귀적 소유권 변경을 하지 않으며 parent media directory나 인접 archive도 건드리지 않습니다. Non-empty directory에는 자동 chown을 시도하지 않습니다. 권한 확인에 실패하면 설치 성공을 보고하지 않고 제한된 수정 방법을 알려줍니다. NFS root-squash에서는 client container의 chown이 차단될 수 있으므로 NFS server에서 숫자 UID/GID 또는 적절한 ACL을 지정해야 합니다. 공유 parent 디렉터리 권한을 완화하지 마세요.

Installer는 설치 시 경로만 검증하고, 기존 NFS mount가 계속 연결된다고 가정합니다. NFS watchdog이나 자동 fallback을 추가하지 않습니다. Docker daemon이 해당 경로에 접근하지 못하면 probe가 실패하며 application을 시작하지 않습니다.

## 네트워크와 브라우저 초기 설정

Runtime Host는 container 내부 port `8080`을 사용합니다. Installer는 host의 `8080`이 비어 있으면 사용하고, 이미 사용 중이면 `127.0.0.1`에 사용 가능한 다른 port를 선택해 실제 URL을 출력합니다. `--port N`은 loopback의 특정 port를 요청하며 이미 사용 중이면 실패합니다. 기본 설치는 UI를 LAN이나 public internet에 노출하지 않습니다.

출력된 `/setup` URL을 열고 첫 Owner의 login과 password를 정하세요. setup code나 CLI claim 단계가 없습니다. 최초 계정은 브라우저에서 한 번만 생성되고 바로 로그인됩니다. 초기 설정 전 LAN 접근을 허용하면 먼저 접속한 사람이 Owner가 될 수 있으므로 본인이 먼저 계정을 만들고 방화벽을 제한하세요.

### 네트워크 바인딩과 HTTPS

기본 설치는 HTTP를 `127.0.0.1`에 bind합니다. LAN 접근을 명시하려면 `--bind 0.0.0.0` 또는 host interface IP를 지정하세요. LAN의 HTTP는 암호화되지 않으므로 방화벽을 제한하고 자격 증명을 다룰 때 HTTPS를 우선하세요. 최초 설정을 LAN에 노출하면 첫 방문자가 Owner를 선점할 수 있습니다.

Runtime Host가 Go TLS listener로 HTTPS를 직접 제공합니다. proxy/TLS container는 없습니다. Compose는 HTTP port(기본 `8080`)와 HTTPS port(기본 `8443`)를 선택한 host address에 publish하고, 기본 address는 loopback입니다. `--port`, `--https-port`로 port를, `--bind 0.0.0.0` 또는 특정 interface IP로 LAN 공개를 명시할 수 있습니다. 기존 설치에서 installer를 다시 실행하면 application release를 변경하지 않고 port/bind mapping만 갱신합니다. 방화벽을 설정하고, 최초 설정 전에 LAN을 열면 첫 방문자가 Owner를 만들 수 있음을 고려하세요.

첫 Owner 생성 후 **시스템 → HTTPS 연결**에서 실제 client가 사용할 DNS 이름/IP를 입력하고 먼저 자체 서명 listener를 켭니다. HTTPS URL로 다시 접속해 해당 이름의 인증서를 신뢰한 뒤 교체할 PEM chain과 일치하는 private key를 업로드합니다. 서버는 key 일치, 유효 기간, 지정한 모든 hostname/IP SAN을 확인합니다. private key 업로드는 HTTPS 연결에서만 허용하고 cleartext HTTP로는 보내지 않습니다. 개인키는 `/data/security/https.json`에 0600 권한으로 저장되고 API 응답에 포함되지 않습니다. HTTPS 요청의 session cookie는 Secure·HttpOnly이며 기존 SameSite/CSRF 정책이 유지됩니다.

HTTPS 화면에서 DNS 도메인 하나에 대해 공개 ACME 인증서를 요청할 수 있습니다. DNS가 이 호스트의 공개 주소를 가리키고 외부 TCP 443이 HTTPS 포트 매핑에 도달해야 하며 설치기에서 `--https-port 443`으로 호스트 443을 공개해야 합니다. Runtime Host가 ACME TLS-ALPN으로 직접 발급하고 개인키는 보호된 ACME 캐시에 저장합니다. 첫 HTTPS 접속에서 발급이 시작되며 실제 인증서를 얻을 때까지 상태는 대기 중이고 인증서가 준비될 때까지 HTTP 리다이렉트는 시작하지 않습니다. 발급 전에는 HTTP 복구 경로가 남으므로 외부 공개를 방화벽으로 제한하세요. 발급 실패는 DNS와 외부 443 접근을 확인하라는 안전한 상태로 표시됩니다. 조건을 확인한 뒤 도메인으로 다시 접속해 재시도하세요. 인증서는 자동 갱신됩니다. 내부 CA는 HTTPS에서 일치하는 PEM 쌍을 입력하며 각 클라이언트가 CA를 신뢰해야 합니다. 자체 서명 인증서는 2년 유효하고 만료 30일 전 Runtime Host 시작 시 자동 교체됩니다. UI에서 미리 교체할 수도 있습니다. 포트 충돌은 안전한 오류로 표시하며 관련 없는 서비스를 중지하지 않습니다.

기존 설치는 일반 재실행 시 release pin, `/data` named volume, archive path, bind 설정을 보존합니다. `--bind`, `--port`, `--https-port`는 network mapping만 수정합니다. TLS 설정과 개인키는 영속 `/data`에 남습니다. UI에서 HTTPS를 끄면 listener만 닫고 설정·인증서·녹화 데이터를 지우지 않습니다. network 변경은 application release upgrade를 의미하지 않습니다.

HTTPS 상태는 저장된 HTTP redirect 선호와 실제 redirect 동작을 따로 표시합니다. HTTPS를 끄면 TLS listener와 HTTP redirect가 중지되지만 인증서 방식, 호스트, 인증서·개인키와 redirect 선호는 보존됩니다. 설정 화면은 현재 브라우저를 공개된 HTTP 포트로 이동시키며 기존 로그인 세션과 CSRF token을 유지합니다. **저장된 HTTPS 설정 다시 켜기**는 기존 설정을 재사용합니다. 유효한 인증서는 그대로 쓰고, 자체 서명 인증서는 기존 만료 정책에 따라 필요할 때 갱신하며, 만료된 사용자 인증서는 안전하게 거부합니다. 비활성화 상태는 Runtime Host 재시작 후에도 유지됩니다.

HTTPS 리다이렉트가 활성화된 경우 v0.2 설치기는 지정한 바인딩 주소와 공개 TLS 포트에서 설정 상태와 HTML을 확인합니다. 로컬 Runtime Host는 Docker Compose를 통해 설정된 호스트명을 확인하고 자체 서명 또는 직접 등록한 인증서의 공개 인증서만 전달합니다. 개인키는 컨테이너 밖으로 내보내지 않습니다. ACME와 구버전 이미지는 시스템의 인증서 신뢰 설정이 필요합니다. 인증서 불일치 등으로 검증에 실패하면 기존 Generation 상태에 따른 재시도 정책이 적용됩니다.

## 일반 운영

Installer는 생성된 Compose 파일을 참조하는 정확한 project/file command prefix를 출력합니다. 모든 동작에 그 prefix를 사용하세요.

```sh
docker compose --project-name integrated-recorder --file /path/to/install/compose.yaml logs -f archiver
docker compose --project-name integrated-recorder --file /path/to/install/compose.yaml stop
docker compose --project-name integrated-recorder --file /path/to/install/compose.yaml start
docker compose --project-name integrated-recorder --file /path/to/install/compose.yaml restart
```

`docker compose ... ps`로 service 상태를 확인하세요. Container health check는 `/healthz`를 확인합니다. Installer는 설치 성공으로 처리하기 전에 `/api/setup/status`와 browser setup route도 검사합니다. `deployment.json`과 Docker image label에 선택된 release identity가 기록됩니다. Runtime Host setup status/API도 Host build identity를 보고합니다. Owner 자격 증명은 Installer가 저장하지 않습니다.

실행 중인 버전은 Installer가 출력한 host port를 사용해 확인할 수 있습니다.

```sh
curl -fsS http://127.0.0.1:<선택한-port>/api/setup/status
```

응답에는 Runtime Host version과 release channel이 포함됩니다. 선택된 source commit과 build timestamp는 설치 디렉터리의 private `deployment.json`에도 기록됩니다.

일반 운영이나 장애 해결을 위해 `docker compose down -v`, `docker volume prune`, 전체 Docker cleanup을 실행하지 마세요. 영속 application data나 관계없는 service를 삭제할 수 있습니다.

## Version pinning과 upgrade

`--upgrade` 없이 Installer를 다시 실행하면 `deployment.json`에 기록된 version을 유지하며 최신 version으로 교체하지 않습니다. 중단된 신규 설치는 pending release를 재개합니다. 명시적으로 요청한 upgrade가 중단되면 `--upgrade`를 다시 지정해 재개하세요. 버전을 지정했던 경우 같은 `--version`도 지정해야 합니다. 일반 재실행은 현재 pin과 다른 pending version의 적용을 거부합니다. Recording directory도 고정되며 일반 재실행으로 변경할 수 없습니다. 버전을 지정하지 않고 `--upgrade`를 재시도해도 진행 중인 릴리스의 태그와 커밋을 유지합니다. Compose를 한 번이라도 시작했다면 재시도 도중 이미지 검증이 실패해도 기존 상태 볼륨이 필요합니다.

새 공식 release로 upgrade하려면 최신 공식 repository checkout에서 유지되는 Installer를 명시적으로 실행합니다.

```sh
./scripts/install.sh --upgrade --recordings-dir /same/absolute/recordings/path
```

Upgrade version 고정은 `--version vX.Y.Z`를 추가합니다. Installer는 선택한 exact tag를 build하고 기존 `/data` volume과 archive bind mount를 재사용합니다. Runtime Host는 기존 generation을 변경하지 않고 후보 이미지의 정확한 version/commit을 가진 별도 generation을 stage합니다. 기존 adapter 및 storage provider pin은 유지됩니다. 이미 설치된 signed release가 있으면 그 release를 우선 사용하고 signature, digest, compatibility를 다시 검증합니다. 디렉터리는 있으나 손상된 release는 즉시 실패하며 image-bundled release로 재해석하지 않습니다. 서명 release 디렉터리가 없는 과거 image-bundled generation은 명시적 upgrade 중 Installer가 전달한 이전 이미지의 정확한 pin으로만 식별합니다.

실패 처리는 durable generation registry를 기준으로 합니다. 후보 activation이 commit되기 전이고 기존 generation이 여전히 active라면 이전 Compose 정의를 복원할 수 있습니다. 이때 pending 후보 metadata와 source는 보존되므로 동일한 `--upgrade` 명령과 지정했던 `--version`으로 재시도합니다. 후보 generation이 이미 active이거나 registry 상태를 확실하게 읽지 못하면 이전 Host를 새 durable 상태 위에 기동하지 않도록 후보 Compose와 pending metadata를 유지합니다. 같은 upgrade를 재시도해 forward recovery를 진행하세요. 강제 rollback을 위해 image를 수동 교체하거나 generation metadata를 편집하지 마세요. Docker image rollback은 application-generation rollback과 같지 않으며 application data schema의 역호환성도 보장되지 않습니다.

Host/container 교체는 Runtime Host의 restartless application-generation handover와 다른 유지보수 작업입니다. Live recording이 없을 때 upgrade하세요. 업그레이드 전 `/data` 전체 named volume과 recordings bind를 함께 백업하세요. generation이 참조하는 기존 signed `runtime/releases` 디렉터리를 보존해야 서명 검증 및 복구가 가능합니다. 재시도나 rollback 과정에서 state volume, archive 또는 release directory를 삭제하지 마세요. release note를 확인하고 이전·후보 image identity를 검증한 뒤 재시도하세요.

기존 수동 Compose 배포나 감지된 `recording-data`/application-state volume은 자동 채택하지 않습니다. Installer는 기존 layout, mount 경로, 소유권을 추측하지 않고 설치를 거부합니다. 이를 보존한 채 별도 검증 migration을 계획하세요. 기존 archive layout을 확인하지 않고 신규 설치에 연결하지 마세요.

## Backup과 복구

서비스를 정지하거나 모든 저장소의 일관된 스냅샷을 같은 시점에 만드세요. 백업 접근을 제한하세요. `/data`의 인증 정보와 비밀 설정은 기본적으로 저장 시 암호화되지 않으며, 게시된 복원본에는 평문이 포함됩니다.

Linux NFS에서 새 복원본을 게시하려면 하드링크와 파일 잠금이 필요합니다. 숨김 경로 `.ir-restored-copies` 전체를 하드링크 관계까지 보존해 한 번에 백업·복구하세요. 녹화 항목과 그에 대응하는 `.linked-restore-v1-*` 디렉터리를 분리하지 마세요. 파일별 복사로 하드링크가 끊기면 재생이 거부됩니다.

1. `/data` named volume 전체와 `/data/recordings`에 별도로 마운트한 호스트 디렉터리를 숨김 파일까지 백업하세요. 숫자 UID·GID와 비공개 권한을 보존하세요. v0.2 볼륨에는 신원·권한 이력, 리스, `/data/security/node-key-v1.json`(생성된 경우 10001:10001, 0600), 서명된 키 봉투를 포함하는 `/data/replication/ciphertext`가 있습니다. 녹화 디렉터리에는 `.ir-restored-copies`가 있습니다. 소유자의 브라우저 복구 자료는 별도로 보호하세요. 키 봉투만으로는 아카이브를 복호화할 수 없습니다.
2. `deployment.json`, `compose.yaml`, `source/<commit>/`과 진행 중인 배포 관련 파일을 포함해 설치 디렉터리를 백업하세요. 메타데이터와 Compose에는 Discovery 주소, 고정한 Witness 공개키와 임계값이 저장됩니다. 외부 TURN 공유 비밀 파일은 안전하게 백업하거나 릴레이 운영자와 교체를 준비하세요.
3. 복원한 노드를 시작하기 전에 기존 노드를 정지하고 오프라인으로 유지하세요. 두 데이터 경로와 설치 디렉터리를 복원하고 호스트 경로, TURN 파일 권한, 고정한 신뢰 설정을 확인한 뒤 동일한 릴리스를 시작하세요. 노드 ID가 같은지 확인하고 기존 녹화를 재생한 뒤 복원본이 있으면 확인하세요. 최신 권한 확인이 필요한 원격 작업에는 정족수를 충족하는 Witness 연결도 필요합니다.

Witness 운영자는 [Witness 상태를 별도로 백업하고 검증해야 합니다](v0.2.0/PROTOCOL_WITNESS_V1.ko.md). `identity-witness backup-inventory`가 출력한 해시를 백업과 독립된 곳에 보관하세요. `identity-witness verify-restore --expected-inventory "$BACKUP_INVENTORY"`가 성공하고 운영자가 키와 주소를 확인할 때까지 복원한 Witness의 외부 요청 수신을 차단하세요. 해당 Witness를 제외한 나머지만으로 기존 임계값을 충족해야 합니다. 2곳 중 2곳이 필요한 구성에서는 이 검증을 통과할 수 없습니다.

문제 해결을 위해 application-state volume을 지우거나 재생성하지 마세요. Startup 문제가 있으면 해당 배포의 logs와 `docker compose ... ps`를 먼저 확인하세요. Archive 권한 오류는 전용 archive directory의 소유권을 수정한 뒤 Installer를 다시 실행하세요. Metadata가 없거나 깨졌으면 새 project를 시작하기 전에 기존 volume을 조사하세요. Password recovery는 로컬 전용이며 Runtime Host의 `reset-password` 명령을 사용합니다.

## Release trust와 Plugin Registry

공식 설치기는 선택한 태그에서 이미지를 빌드합니다. 공식 숫자 버전의 stable 설치에는 `IR_RELEASE_TRUSTED_KEYS_JSON`에 고정된 Ed25519 공개 키를 설정합니다. 개인 서명 키는 필요 없습니다. 사용자 키 목록이 가득 찼거나 공식 키 ID와 값이 충돌하면 자동 활성화를 기본으로 끕니다. 검증되지 않은 업데이트에서 신뢰 키를 가져오지 마세요.

자동 업데이트를 지원하는 Runtime Host를 처음 도입할 때는 **녹화가 없는 시간에 위 설치기로 이미지를 한 번 교체**하세요. 이전 Host의 웹 업데이트로 PID 1을 바꿀 수 없습니다. 이미지 전환 중에는 설치기가 해당 설치의 완료 확인 파일을 기록할 때까지 백그라운드 변경을 보류합니다. 확정 후 확인 파일 기록이 실패한 경우 검증된 이미지와 데이터를 유지하고 설치기의 복구 안내를 따르세요.

설정 완료 후 약 15분마다 더 높은 stable 버전을 찾고 서명·크기·해시·호환성을 확인한 뒤 세대를 교체합니다. 사용자가 직접 준비한 업데이트가 우선합니다. 설치기 실행 시 `IR_APPLICATION_AUTO_UPDATE=0`으로 자동 업데이트를 끄거나 `1`로 다시 켜면 선택이 유지됩니다. 직접 관리하는 Compose에서는 `IR_APPLICATION_AUTO_UPDATE_INTERVAL_SECONDS`로 원격 조회 간격을 60~86400초로 설정할 수 있습니다. 로컬 서명 파일은 명시적으로 켜야 하며 개발 채널은 자동 적용하지 않습니다. `deployment.json`에 고정된 이미지 버전과 실행 중인 애플리케이션 버전은 다를 수 있습니다. **시스템 → 업데이트**(`/system/updates`)에서 마지막 확인과 적용 시각을 확인하세요. 롤백한 버전은 더 높은 버전이 나오거나 관리자가 명시적으로 적용하기 전까지 다시 자동 적용하지 않습니다.

새 버전이 기본이 된 뒤에도 진행 중인 녹화는 각각 [연속성을 검증](ACTIVE_RECORDING_ENGINE_HANDOVER.md)합니다. 조건이 맞지 않으면 기존 세대에서 계속 녹화합니다. 애플리케이션 자동 업데이트 설정은 플러그인의 별도 Registry 확인 주기에 영향을 주지 않습니다.

| 대상 | 녹화 중 동작 |
| --- | --- |
| HLS | 이미 받은 세그먼트를 기록합니다. 소스 실행 파일까지 바뀌면 같은 방송인지, 마지막 저장 바이트가 일치하는지, 다음 세그먼트가 이어지는지 확인합니다. |
| SOOP Grid 등 연속 입력 | 각 트랙의 저장 단위가 끝나면 새 엔진이 읽기를 이어갑니다. 입력 연결을 연 기존 프로세스는 해당 연결이 끝날 때까지 유지하고 새 연결에는 새 플러그인을 씁니다. |
| 기본 로컬 저장소와 공식 NFS | 신뢰 정보·프로토콜·인스턴스·설정이 같고 같은 원본을 읽을 수 있을 때만 새 실행 파일로 옮깁니다. 저장 경로 변경은 자동 적용하지 않습니다. |
| 웹 | 열려 있는 탭은 현재 화면과 입력을 유지하고 진행 상황을 다시 구독합니다. 새 UI는 새 탭이나 다음 페이지 로드에 적용됩니다. |
| Runtime Host와 컨테이너 | 녹화가 없는 점검 시간에 설치기로 교체합니다. |

공식 Plugin Registry catalog는 application update trust와 별도로 설정되어 기본 plugin discovery/update behavior를 유지합니다. Plugin artifact와 desired state는 `/data` 아래에 저장됩니다. Plugin lifecycle update와 Docker image rebuild/replacement는 별개의 동작입니다.

### v0.2 개발 빌드의 분산 신원 설정

로컬 녹화에는 이 설정이 필요 없습니다. 분산 기능을 지원하는 버전을 설치한 뒤 기존 설치기에 `--identity-network-config /absolute/public-network.json`을 지정합니다. 설치 디렉터리가 기본값이 아니면 기존 `--install-dir`도 지정합니다. 이 옵션은 애플리케이션 버전을 바꾸지 않습니다.

```json
{
  "discovery": ["https://d1.example.org", "https://d2.example.org"],
  "threshold": 2,
  "witnesses": [
    {"url": "https://w1.example.org", "public_key": "<W1>"},
    {"url": "https://w2.example.org", "public_key": "<W2>"},
    {"url": "https://w3.example.org", "public_key": "<W3>"}
  ]
}
```

주소와 자리표시자를 모두 교체합니다. Discovery 2~8곳과 Witness 2~16곳의 서로 다른 HTTPS 호스트를 지정합니다. 임계값은 전체 키의 과반수 이상이어야 합니다(4개면 최소 3개). 저장된 설정도 이 기준에 미달하면 거부합니다. 원격 작업을 시작하기 전에 노드마다 같은 신뢰 키 집합과 임계값을 적용합니다. 공개키는 독립 운영자에게 별도 경로로 확인한 Ed25519 32바이트를 패딩 없이 base64url로 인코딩합니다. 호스트명 차이가 운영 독립성을 보장하지 않습니다. 2/3 응답은 전역 합의의 증명이 아닙니다. 키와 주소는 Compose와 설치 메타데이터에 남으므로 개인키나 인증정보를 넣지 마세요.

재실행 시 파일 경로를 생략하면 저장된 값을 유지합니다. 중단된 설치는 같은 설정으로 먼저 완료합니다. `--disable-identity-network`는 로컬 데이터와 키 이력을 지우지 않고 두 서비스 설정을 제거합니다. 설정 제거 또는 quorum 상실 시 최신성 검사가 필요한 원격 작업은 거부됩니다.

### 선택적 피어 릴레이 (v0.2 개발 빌드)

UDP STUN은 `--peer-stun-urls 'stun:stun.example.org:3478'`로 지정합니다. STUN과 TURN 목록은 각각 쉼표로 구분한 URI를 최대 8개까지 받습니다. DNS 이름, IPv4 또는 대괄호로 감싼 IPv6 주소를 사용해 `scheme:host[:port]`로 쓰고 `//`, 경로, 인증 정보, 프래그먼트는 넣지 않습니다. TURN에만 `?transport=tcp` 또는 `?transport=udp`를 붙일 수 있습니다. 현재 ICE 구현은 `stuns:`를 지원하지 않으며 보안 연결을 임의로 평문으로 바꾸지 않습니다. 저장된 URI가 거부되면 재시도할 때 올바른 목록을 명시하세요. 설치기의 형식 검사만으로 실제 연결 가능 여부를 알 수는 없습니다.

직접 관리하는 coturn REST 배포에서는 설치 명령에 `--peer-turn-urls 'turns:relay.example.org:5349?transport=tcp' --peer-turn-secret-file /absolute/private/turn-secret`을 추가하고 주소를 실제 값으로 교체합니다. 컨테이너 UID 10001이 읽을 수 있는 소유자 전용(0400 또는 0600) 일반 파일을 사용합니다. 심볼릭 링크는 허용하지 않으며 줄바꿈 포함 1024바이트 이하, 앞뒤 공백 제거 후 32바이트 이상이어야 합니다. 공유 비밀을 맡길 수 있는 노드만 등록합니다. 비밀값은 URL, 네트워크 JSON, 로그, 명령행 인수에 넣지 않습니다.

설치 후 교체할 때는 기존 파일이 없어도 새 파일 경로를 명시할 수 있습니다. 경로를 생략한 재시도에는 저장된 파일이 필요합니다. 릴레이 시험은 `--peer-ice-relay-only`를 지정하고 실제 릴레이 연결과 데이터 전송을 확인합니다. 직접 연결 협상을 다시 허용하려면 `--no-peer-ice-relay-only`, ICE 서버 설정을 모두 제거하려면 `--disable-peer-ice`를 사용합니다.
