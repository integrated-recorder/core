# Integrated Recorder 0.2.7

## 녹화 중 자동 업데이트

**v0.2.6에서 처음 전환할 때는 녹화가 없는 시간에 Docker 이미지를 교체하세요.** 웹 업데이트는 앱을 바꾸지만 자동 전환을 담당하는 Runtime Host는 기존 이미지에 남습니다.

공식 설치기의 기존 설치라면 설치 디렉터리와 상태 볼륨, 녹화 저장소를 백업하고 현재 녹화와 쓰기 작업이 끝난 뒤 진행하세요. `IR_INSTALL_DIR`에는 기존 `deployment.json`이 들어 있는 디렉터리를 지정합니다. [v0.2.7 소스](https://github.com/integrated-recorder/core/tree/v0.2.7)에서 아래 명령을 실행하세요.

```sh
./scripts/install.sh --install-dir "${IR_INSTALL_DIR:?Set the existing installer directory}" --upgrade --version v0.2.7
```

**시스템 → 업데이트**에서 Host와 애플리케이션 버전, 자동 업데이트 상태를 확인하세요. 기존 설치기의 업그레이드는 녹화 경로와 볼륨을 유지합니다. NFS를 쓰는 경우에도 새 볼륨으로 바꾸거나 데이터를 다시 가져올 필요가 없습니다.

## 다음 업데이트부터 달라지는 점

- 공식 설치는 설정을 마친 뒤 약 15분마다 더 높은 정식 버전을 찾습니다. 서명, 체크섬, 크기와 호환성을 확인하고 새 Control과 Engine을 준비합니다. 사용자가 직접 준비한 업데이트를 존중하며 수동으로 되돌린 버전의 자동 재적용을 보류합니다.
- **HLS**는 확정된 세그먼트 경계에서 녹화를 넘깁니다. 소스가 바뀌면 같은 방송인지, 직전 미디어 바이트와 다음 구간이 이어지는지 확인합니다. 검증할 수 없는 녹화는 이전 엔진이 계속 처리합니다.
- **연속 바이트·패킷·MPEG-TS**는 각 트랙의 저장 단위를 확정하고 기존 연결에서 읽기를 이어갑니다. SOOP Grid처럼 되감을 수 없는 입력을 연 프로세스는 연결 종료까지 남을 수 있습니다. 다음 연결은 새 플러그인이 담당합니다.
- **저장소**는 호환되는 기본 로컬 저장소와 공식 NFS 제공자의 업데이트를 지원합니다. 같은 저장소와 설정을 확인할 수 있을 때만 넘깁니다. 다른 디렉터리로 자동 이전하지 않습니다.
- **웹**은 열려 있는 화면과 입력값을 유지하고 진행 상태를 다시 구독합니다. 새 웹 화면은 다음 페이지 로드에서 적용됩니다.

설치기를 실행할 때 `IR_APPLICATION_AUTO_UPDATE=0`을 지정하면 앱 자동 적용을 끌 수 있습니다. `1`로 다시 켤 수 있습니다. 플러그인 Registry의 확인 주기는 별도입니다. Runtime Host 자체를 교체하거나 컨테이너를 재시작할 때는 계속 점검 시간이 필요합니다. Host 강제 종료 시에는 기존 기록을 보존하고 중단 상태로 복구합니다.

[설치·복구 안내](https://github.com/integrated-recorder/core/blob/v0.2.7/docs/DEPLOYMENT.ko.md) · [녹화 인계 조건](https://github.com/integrated-recorder/core/blob/v0.2.7/docs/ACTIVE_RECORDING_ENGINE_HANDOVER.md)

## English

**Upgrade the Docker image once in a maintenance window to install the new Runtime Host.** A web update on v0.2.6 leaves the old Host in place. Back up the installation, state volume and recordings, finish active writes, and run the installer command above from the v0.2.7 checkout. Use the directory containing the existing `deployment.json`.

Official installs check for newer signed stable applications approximately every 15 minutes. Compatible recordings move at verified segment or track boundaries. The old engine keeps any recording that cannot safely move. Non-seekable inputs keep their original upstream connection. Browser tabs retain their current UI until the next page load. Set `IR_APPLICATION_AUTO_UPDATE=0` when running the installer to opt out of automatic app activation. Registry checks are separate. Host replacement, container restarts and crashes are outside the live handover guarantee.
