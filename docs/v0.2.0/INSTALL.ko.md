# v0.2 개발 후보 설치와 외부 인수 준비

공개 릴리스가 없는 개발 후보를 **시험 전용 Linux Docker 호스트**에 설치한다. 운영 RC12와 같은 Docker 데몬, 볼륨, 녹화 폴더를 공유하지 않는다. 설치 디렉터리만 다르게 지정해도 Compose 프로젝트와 볼륨 이름은 같다. 각 Recorder에 로컬 Docker Engine, Compose v2.20 이상, Git, Python 3.9 이상이 필요하다.

## 소스와 버전 고정

아래에서 한 번 정한 전체 SHA를 모든 호스트에 전달한다. 각 호스트에서 브랜치의 새 HEAD를 따로 선택하지 않는다. 검증된 후보로 한정하려면 결과 보고서의 40자리 SHA를 사용한다.

```sh
set -eu
git clone --single-branch --branch feat/v0.2-m0-foundation https://github.com/integrated-recorder/core.git ir-core
cd ir-core
printf '검증한 개발 커밋 전체 SHA: '; read -r SHA
test "${#SHA}" -eq 40
git merge-base --is-ancestor "$SHA" origin/feat/v0.2-m0-foundation
git checkout --detach "$SHA"
test "$(git rev-parse HEAD)" = "$SHA"
```

설치기는 명시한 SHA가 공식 개발 브랜치 이력에 있고 기준 bcb21fde 이상인지 독립 체크아웃에서 검증한다. 로컬 변경을 빌드하지 않는다. `0.2.0-dev.g<전체 SHA>`와 커밋 시각을 주입한다. 런타임 호환 채널은 prerelease다. 배포 기록의 tag 필드는 내부 버전 식별자이며 Git 태그가 아니다. development_branch를 기록하고 두 manifest 검증 플래그는 false다. 공개 서명본이 아니다. 이미지 라벨과 바이너리 식별자 검사는 그대로 수행한다.

## Recorder 신규 설치

```sh
./scripts/install.sh --dev-commit "$SHA" --install-dir "$HOME/ir-v02" --recordings-dir /srv/ir-test/recordings
```

전용 경로는 설치 사용자가 생성할 수 있거나 미리 UID/GID 10001에 쓰기 권한이 있어야 한다. 기존 경로의 소유권을 일괄 변경하지 않는다. 출력된 loopback URL에서 Owner를 생성한다. 원격 관리 시 예를 들어 로컬 PC에서 `ssh -N -L 18080:127.0.0.1:8080 user@recorder-a`로 연결하고 실제 호스트 포트에 맞춰 `http://127.0.0.1:18080/setup`을 연다. Owner 생성 전 외부에 열지 않는다.

## 분산 시험

1. [Discovery 2대, Witness 3대](SERVICES.ko.md)를 준비하고 독립적으로 확인한 공개 키와 DNS 이름으로 각 Recorder 호스트에 `$HOME/identity-network.json`을 작성한다. 호스트와 컨테이너가 신뢰하는 CA를 사용한다.
2. [전용 TURN](TURN.ko.md)을 구성한다. 공유 비밀은 승인된 시험 노드에만 파일로 배포한다. 제3자에게 제공하는 공개 설정과 분리한다.
3. 각 Recorder의 웹 설정에서 실제 호스트명에 맞는 신뢰된 HTTPS 인증서를 적용한다. 설치 출력의 HTTPS 포트로 접속할 수 있도록 시험 방화벽을 제한하고 DNS를 설정한다. 아래 명령에서 IP를 해당 호스트의 시험망 주소로 바꾼다. HTTP도 같은 인터페이스에 바인딩되므로 리다이렉트를 켜고 외부 HTTP 접근을 차단한다. Passkey 등록부터 동일한 HTTPS origin을 유지한다.

```sh
./scripts/install.sh --install-dir "$HOME/ir-v02" --bind 192.0.2.10 \
  --identity-network-config "$HOME/identity-network.json" \
  --peer-stun-urls stun:turn.example.org:3478 \
  --peer-turn-urls 'turn:turn.example.org:3478?transport=udp' \
  --peer-turn-secret-file /etc/ir-peer-turn-secret
```

4. 설정에서 신원과 Passkey를 만들고 두 번째 노드를 위임한다. 새 인증 세션을 확인한다. 두 노드에서 직접 경로를 확인한 뒤 시험망에서 직접 경로를 차단해 자동 중계 대체를 별도로 측정한다. 강제 중계 시험은 양단에서 `./scripts/install.sh --install-dir "$HOME/ir-v02" --peer-ice-relay-only`를 실행한다. 종료 시 `--no-peer-ice-relay-only`로 복구한다. 설치 변경으로 컨테이너가 재생성될 수 있으므로 시험 녹화를 시작하기 전에 적용한다.
5. 시험 PC에 동일 커밋을 체크아웃하고 web 디렉터리에서 npm ci와 npx playwright install chromium을 실행한다. 아래 명령은 실제 주소로 바꿔 각 경로 시험 중 실행한다. 브라우저에서 직접 로그인한다. selected pair와 별도로 TURN 서버 통계, 두 NAT 및 원본 해시를 기록한다.

```sh
cd web
node scripts/observe-peer-route.mjs --bundled "$SHA" direct https://a.example.org:8443 https://b.example.org:8443
# 중계 경로로 전환한 후
node scripts/observe-peer-route.mjs --bundled "$SHA" relay https://a.example.org:8443 https://b.example.org:8443
cd ..
```

## RC12와 재시도

기본 신규 설치는 계속 공개 릴리스를 선택한다. RC12를 명시하려면 **다른 빈 시험 호스트**에서 아래 첫 명령을 사용한다. 업그레이드는 전체 /data와 녹화 경로를 일관되게 백업하고 복구를 확인한 격리 시험본에만 실행한다.

```sh
./scripts/install.sh --version v0.1.0-rc.12 --install-dir "$HOME/ir-v02" --recordings-dir /srv/ir-test/recordings
./scripts/install.sh --upgrade --dev-commit "$SHA" --install-dir "$HOME/ir-v02"
```

반복 실행은 `./scripts/install.sh --install-dir "$HOME/ir-v02"`로 고정 버전을 유지한다. 중단 시 같은 명령과 같은 SHA로 재시도한다. 활성화 이후 pending 상태에서 이전 이미지를 강제로 시작하거나 메타데이터를 삭제하지 않는다. 개발판은 후속 개발 커밋으로만 명시적으로 업그레이드한다. RC12 복귀는 격리된 별도 환경에서 이전 전체 백업으로만 시험한다.

## 기존 개발 설치와 NFS named volume

설치기의 기존 프로젝트와 `deployment.json`을 사용한다. 녹화를 종료하고 설정·아카이브를 함께 백업한 후 원래 archiver 컨테이너를 남겨 둔다. 최초 전환에서는 설치기가 그 컨테이너의 /data 볼륨과 /data/recordings의 실제 마운트를 검사한다. Docker named volume은 기존 이름으로 external·nocopy 설정을 기록한다. Docker가 관리하는 기존 NFS 옵션을 유지하며 UID/GID 10001 쓰기 검사는 해당 볼륨 안에서만 수행한다. 수동 override로 볼륨을 바꿨던 경우에도 설치기 실행 후에는 생성된 compose.yaml을 사용한다. 마운트 확인 실패 시 새 볼륨으로 대체하지 않는다.

fe54ae6d의 번들 storage.local에는 용량 조회 실행 코드가 없다. 최초 한 번은 위의 `--upgrade --dev-commit "$SHA"` 명령으로 이미지를 교체한다. 아래 두 옵션도 함께 지정하면 이후 앱 업데이트를 웹에서 선택할 수 있다. 설치 경로는 처음 사용한 경로와 같아야 한다. 이미 서명된 앱이 활성화된 경우 이미지 교체만으로 해당 앱을 덮어쓰지 않는다.

### 개발용 서명 번들로 웹 업데이트 활성화

선택 사항이다. 공식 릴리스 키와 분리한 운영자 전용 Ed25519 키를 사용한다. 서명용 개발 PC에서 Python cryptography로 한 번만 생성한다. 기존 키를 덮어쓰지 않는다.

```sh
umask 077
python3 - <<'PY'
from pathlib import Path
from base64 import b64encode
import json
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PrivateFormat, PublicFormat, NoEncryption
folder = Path.home() / ".ir-dev-signer"
folder.mkdir(mode=0o700)
key = Ed25519PrivateKey.generate()
pub = key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
seed = key.private_bytes(Encoding.Raw, PrivateFormat.Raw, NoEncryption())
(folder / "private.b64").write_bytes(b64encode(seed + pub))
(folder / "trust.json").write_text(json.dumps([{"key_id":"dev-local","public_key_base64":b64encode(pub).decode()}]))
PY
```

Recorder에 **trust.json만** 안전하게 복사하고 원본 공개키와 대조한다. 개인키는 개발 PC에만 보관한다. 아래 예시는 기존 설치 경로가 ~/ir-v02인 경우다. inbox는 다른 파일이 없는 전용 디렉터리로 마련한다. 컨테이너에는 읽기 전용으로 연결된다.

```sh
mkdir -m 755 "$HOME/ir-dev-inbox"
./scripts/install.sh --install-dir "$HOME/ir-v02" --upgrade --dev-commit "$SHA" \
  --dev-update-dir "$HOME/ir-dev-inbox" --dev-trust-file "$HOME/trust.json"
```

이후 Control Plane·Recorder Engine 변경을 반영할 때는 신뢰하는 개발 PC의 Core 체크아웃에서 다음을 실행한다. Go, Git, Python 3.9+, Docker와 대상 아키텍처 빌드 지원이 필요하다. 공개 개발 브랜치의 정확한 push CI 성공 이력을 확인한 뒤 해당 소스로 빌드하며, 운영자의 개발 키로 기존 release-pack 매니페스트를 서명한다. GitHub 공식 배포 서명이 아니다.

```sh
git fetch origin feat/v0.2-m0-foundation
printf '대상 커밋 전체 SHA: '; read -r TARGET
git merge-base --is-ancestor "$SHA" "$TARGET" && git merge-base --is-ancestor "$TARGET" FETCH_HEAD || exit 1
mkdir -p "$HOME/ir-signed"
chmod 755 "$HOME/ir-signed"
./scripts/pack-dev-update.sh --sha "$TARGET" --arch amd64 \
  --inbox "$HOME/ir-signed" --key-file "$HOME/.ir-dev-signer/private.b64" --key-id dev-local
```

arm64 서버는 `--arch arm64`를 사용한다. 완성된 `$HOME/ir-signed/$TARGET` 디렉터리 전체를 Recorder의 `$HOME/ir-dev-inbox/$TARGET`으로 전달한다. 서명 환경과 분리된 서버에서 새 임시 디렉터리에 복사한 후 동일 파일시스템에서 이름을 바꾼다. UID 10001이 읽을 수 있게 하고 기존 번들을 덮어쓰지 않는다.

시스템 → 업데이트에서 전체 SHA를 입력하고 **업데이트 확인 → 다운로드 및 검증 → 활성화**를 실행한다. 이 모드의 앱 원본은 로컬 서명 번들로 한정된다. UI에 개인키를 입력하거나 Docker 소켓을 컨테이너에 연결할 필요가 없다. 재시작 시에도 설치한 앱의 검증에 사용한 공개키가 필요하다. Runtime Host·번들 Provider가 바뀌면 이미지 업데이트가 별도로 필요하다. CHZZK는 플러그인 화면에서 공식 Registry를 통해 별도 설치한다.

### 기존 개발 설치에서 정식 0.2.0으로 웹 전환

개발 커밋 입력란은 정식 버전을 받지 않는다. 기존 Host에 최초 한 번 정식 서명 키와 읽기 전용 패키지를 연결한다. 기존 설치 사용자로 실행한다. 녹화를 종료하고 설정·인증·runtime/releases를 포함한 /data, 녹화 아카이브, Compose와 deployment.json을 함께 백업한다. 설치 중단 상태거나 별도 Compose override를 사용하는 경우 먼저 실제 구성을 확인한다.

이 개발 브랜치의 도구를 사용한다. 설치 경로는 실제 deployment.json이 있는 디렉터리로 지정한다.

```sh
python3 scripts/prepare-stable-web.py --install-dir "$HOME/ir-v02"
```

이전 이미지에서 상속한 저장소 실행 버전과 현재 이미지가 선택한 버전이 달라 `inherited provider pins`로 중단될 수 있다. 이 경우에만 먼저 이 수정이 포함된 CI 통과 커밋을 체크아웃하고 기존 설치기에서 개발 Host를 갱신한다. 설치 경로를 다시 확인한다. 이전 개발 버전에서 서명된 앱을 사용한다면 해당 앱 검증 키도 유지해야 한다.

```sh
./scripts/install.sh --install-dir "$HOME/ir-v02" --upgrade --dev-commit "$(git rev-parse HEAD)"
python3 scripts/prepare-stable-web.py --install-dir "$HOME/ir-v02"
```

도구는 공식 0.2.0 배포에서 사전 검증한 SHA256SUMS에 고정하여 해당 아키텍처 파일을 내려받는다. 검증키 원본 32바이트의 SHA-256은 `82c4baee0671aa3abd361cbdbc57165e5df3ca5fc2af2482bfb7f581ad48aca9`이다. 기존 키도 계속 신뢰할 수 있는 경우에만 진행한다. 기존 compose.yaml은 compose.before-stable-0.2.0.yaml로 보관한다. 도구는 컨테이너를 직접 변경하지 않는다.

1. 출력된 Compose 명령으로 기존 이미지의 archiver만 재생성한다. 마운트·바인딩·계정을 확인한다.
2. 브라우저의 시스템 → 업데이트에서 업데이트 확인을 누른다. **검증됨**, **0.2.0**, 커밋 `46f5f4b092755bfd9bcc08e7f8b45bb40376c866`을 확인한다. 다운로드 및 검증 → 활성화를 진행한다.
3. 새로고침 후 애플리케이션과 Control·Engine의 커밋을 확인한다. Runtime Host와 번들 Provider 버전은 기존 이미지 기준이다. 기존 아카이브와 재생을 확인한다.

실패하면 현재 활성 세대를 먼저 확인한다. 준비 명령은 동일 경로에 다시 실행할 수 있다. 활성화 후에는 이전 Compose로 되돌리거나 기존 설치기로 덮어쓰지 않는다. 재기동에도 등록한 검증 키가 필요하다. 업데이트 원본은 0.2.0에 고정된다. 향후 GitHub stable 채널을 사용하려면 정식 앱 활성화를 확인한 후 검증 키를 유지하고 IR_RELEASE_BUNDLE_DIR 설정을 제거해 Host를 재시작한다.
