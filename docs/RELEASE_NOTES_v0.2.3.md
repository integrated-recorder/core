# Integrated Recorder 0.2.3

## 기존 NFSv3 녹화를 그대로 사용하기

[공식 NFSv3 플러그인 0.1.0](https://github.com/integrated-recorder/storage.nfs/releases/tag/v0.1.0)은 Core와 별도로 설치합니다. 기존 Docker NFSv3 볼륨을 쓰는 경우, 같은 디렉터리를 플러그인으로 열어 녹화를 이어갈 수 있습니다. 다른 서버로 파일을 옮기거나 기존 저장소를 초기화하지 않습니다. 플러그인 설치만으로 기본 저장소가 바뀌지 않습니다.

1. 설치 디렉터리와 상태 볼륨, 녹화 저장소 전체를 백업하세요. 기존 이미지, 마운트, 설정, 숨김 디렉터리와 하드링크를 보존하세요. 진행 중인 녹화와 업데이트를 끝내고 자동 녹화 및 다른 노드의 쓰기도 중지하세요.
2. **Runtime Host를 v0.2.3으로 업데이트하세요.** 기존 웹 업데이트는 Control Plane과 Engine만 갱신합니다. 공식 설치기로 관리하는 환경에서는 v0.2.3 소스 디렉터리에서 아래 명령을 실행합니다. `IR_INSTALL_DIR`은 기존 `deployment.json`이 있는 디렉터리입니다. 기존 볼륨을 삭제하거나 새 설치로 덮어쓰지 마세요.

```sh
./scripts/install.sh --install-dir "${IR_INSTALL_DIR:?Set the existing installer directory}" --upgrade --version v0.2.3
```

3. **플러그인 → Registry 새로고침 → NFSv3 → 설치**를 선택합니다. **저장소 → 저장소 인스턴스 → 인스턴스 추가**에서 NFSv3를 선택하고 설정을 저장한 뒤 연결을 검사합니다.
4. 예를 들어 마운트가 `192.168.1.20:/volume1/media`이고 그 안의 `archive`가 기존 녹화 루트라면 서버에는 `192.168.1.20`, 내보낸 경로에는 `/volume1/media`, 하위 디렉터리에는 `archive`를 입력합니다. 내보낸 경로 자체가 녹화 루트이면 하위 디렉터리는 비웁니다. 컨테이너 경로 `/data/recordings`를 NAS 경로로 입력하지 마세요.
5. **기존 NFS 보관 데이터 인계 → 같은 보관 데이터 확인 후 인계**를 선택하세요. 기존 마운트와 플러그인이 녹화 및 내부 관리 경로에서 서로의 임시 파일을 확인하고, 녹화 헤더와 삭제 기록의 목록·크기·SHA-256이 일치해야 전환됩니다. 전체 미디어를 다시 해싱하지 않으므로 백업은 보관하세요. 빈 저장소로 처음 시작할 때만 일반 활성화를 사용하세요.
6. 기본 저장소, 이전 녹화 목록과 재생을 확인하세요. 짧은 새 녹화를 점검하고 재시작 후 다시 확인한 다음 자동 녹화를 재개하세요. 기존 마운트로 돌아가려면 쓰기를 멈추고 같은 경로의 로컬 인스턴스에서 **기존 보관 데이터를 로컬 저장소로 인계**를 선택하세요.

### 제한 및 복구

- Linux 커널 NFSv3 서버를 기준으로 검증합니다. NFS-Ganesha의 메모리 전용 MEM 구성은 파일 교체 검사에 실패해 지원 대상에서 제외합니다.
- 저장소 전환 시 Runtime Host의 엔진 준비 시간 설정(`IR_ENGINE_READY_TIMEOUT_SECONDS`, 기본 600초)을 작업 제한 시간에 더합니다. 설정 저장과 연결 검사의 제한은 그대로입니다. 요청이 끊겼다면 재시도하기 전에 현재 기본 저장소부터 확인하세요.
- 믿을 수 있는 사설망 안에서만 사용하세요. Linux amd64·arm64에서 NFSv3 TCP와 AUTH_SYS를 사용합니다. 서버는 사설 IPv4 또는 해당 주소 하나로 해석되는 이름이어야 합니다. TCP 111, mountd, 2049 접근과 컨테이너 사용자(기본 UID/GID 10001)의 읽기·쓰기·이름 변경·삭제 권한을 확인하세요. [지원 조건](https://github.com/integrated-recorder/storage.nfs/tree/v0.1.0)을 확인하고 NAS를 인터넷에 공개하거나 컨테이너에 특권을 추가하지 마세요.
- 인계는 신뢰된 두 경로가 같은 저장소에 연결되는지 검사합니다. 과거 녹화 전체의 무결성이나 별도 클라이언트의 쓰기 중단까지 증명하지 않습니다. 다른 경로 또는 복제한 디렉터리는 인계할 수 없습니다. 기존 마운트는 컨테이너 시작과 별도 읽기 전용 복원본에 계속 쓰입니다.
- 실패하면 활성 저장소와 실행 세대를 먼저 확인하고 마운트와 권한, 미완료 작업을 점검하세요. 이미 인계된 동일 요청을 재시도해도 새 세대는 추가되지 않습니다. 활성화 여부가 불확실하면 이전 이미지를 강제로 기동하지 말고 보류 기록을 보존하세요.

## English

Storage activation and adoption now reserve the configured Engine readiness time in addition to the normal operation timeout. Connection checks and configuration edits keep their original time limits.

The [official NFSv3 provider](https://github.com/integrated-recorder/storage.nfs/tree/v0.1.0) is installed separately from the Registry. Back up the installation, state volume and complete archive. Keep the existing mount and stop all writers. Upgrade the **Runtime Host** with the installer command above. A web application update alone keeps the old Host.

In **Plugins**, refresh the Registry and install NFSv3. In **Storage**, add an instance with the server, absolute export and optional existing relative subdirectory. Check the connection, then select **Adopt existing NFS archive** only for the same archive root. A fresh challenge must be visible both ways in both namespaces. Existing media stays in place. Verify playback, new writes and restart. To go back, stop writers and adopt the same archive into the original local instance. Keep the mount for startup and restored copies.

The Host also compares recording header and deletion marker inventories, sizes and SHA-256 digests. Use a trusted private network and a single writer. The check does not validate every historical byte or fence external clients. If an operation fails, check the active generation and storage first. Preserve pending state and avoid forcing an older image. The test server uses kernel NFSv3. NFS-Ganesha's in-memory MEM configuration failed atomic replacement testing and is unsupported.
