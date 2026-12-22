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
