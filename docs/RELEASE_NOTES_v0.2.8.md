# Integrated Recorder 0.2.8

## NFSv4와 Kerberos를 사용하는 저장소

[공식 NFS 플러그인 0.2.1](https://github.com/integrated-recorder/storage.nfs/releases/tag/v0.2.1)이 NFSv3와 NFSv4.0·4.1·4.2를 지원합니다. **기존 NFSv3 설정은 계속 사용할 수 있습니다.** 기본값은 NFSv3와 AUTH_SYS이며 기존 저장소를 자동으로 다른 인증 방식으로 바꾸지 않습니다.

- 용량 조회에 선택한 버전과 인증 설정을 전달합니다. 용량을 확인할 수 없으면 다른 디스크 수치로 대체하지 않습니다.
- NFS 플러그인 0.2.1은 v4 연결이 여러 예약 포트를 사용하고 있을 때 v3 연결이 거부될 수 있던 문제를 수정합니다. 서버의 포트 정책은 그대로 유지하세요.
- 같은 보관소를 가리키는 두 공식 NFS 인스턴스 사이에서 녹화를 복사하지 않고 인계할 수 있습니다. 로컬에 마운트한 NFS와 공식 플러그인 사이의 인계도 지원합니다.
- 녹화 중 공식 NFS 플러그인을 교체할 때는 게시자, 프로토콜, 설정과 원본 접근을 확인합니다. 인증 설정이나 경로를 바꾸는 작업은 자동 교체 대상에서 제외합니다.

## 기존 설치 업데이트

**용량 조회·인계·플러그인 교체를 모두 적용하려면 Runtime Host 이미지도 0.2.8로 교체하세요.** 웹 업데이트만 하면 기존 Host가 남습니다.

공식 설치기를 사용했다면 기존 설치 디렉터리와 상태 및 녹화 볼륨을 백업하고, 녹화와 쓰기가 끝난 뒤에 진행하세요. `IR_INSTALL_DIR`에 기존 `deployment.json`이 있는 디렉터리를 지정하고 [v0.2.8 소스](https://github.com/integrated-recorder/core/tree/v0.2.8)에서 실행하세요.

```sh
./scripts/install.sh --install-dir "${IR_INSTALL_DIR:?Set the existing installer directory}" --upgrade --version v0.2.8
```

**시스템 → 업데이트**에서 Host와 애플리케이션 버전을 모두 확인하세요. 기존 볼륨과 NFS 마운트를 유지합니다. 설정이 일치하지 않아 설치기가 멈추면 재설치하거나 볼륨을 지우지 말고 [설치·복구 안내](https://github.com/integrated-recorder/core/blob/v0.2.8/docs/DEPLOYMENT.ko.md)를 확인하세요.

## 계정 연결과 인계

1. **플러그인 → Registry 새로고침**에서 NFS 0.2.1을 설치하거나 업데이트합니다. **저장소 → 저장소 인스턴스**에서 NFS를 추가합니다.
2. Kerberos를 쓸 때는 Recorder 자체의 HTTPS를 활성화하고 인증서를 확인한 뒤 HTTPS 주소에서 설정하세요. 서버 이름(예: `nas.example.org`), NFSv4 의사 루트 기준 경로(예: `/recordings`), 버전과 인증 방식을 선택합니다. 서버가 지원한다면 전송 데이터도 암호화하는 `krb5p`를 권장합니다.
3. 사용자 ID(예: `recorder@EXAMPLE.ORG`), KDC, 암호를 입력하고 연결을 검사합니다. NAS 관리 계정만으로는 Kerberos에 로그인할 수 없습니다. 단일 realm, 서버 이름과 일치하는 NFS 서비스 주체, KDC(TCP 88), NFS(TCP 2049), 시간 동기화와 파일 쓰기 권한이 필요합니다.
4. 새 빈 저장소라면 활성화합니다. 기존 녹화가 있다면 기존 설정을 유지한 채 같은 폴더에 연결되는 별도 인스턴스에서 **기존 NFS 보관 데이터 인계**를 선택합니다. v3에서 사용한 내보내기 경로가 v4에서 달라질 수 있습니다. 양쪽 검증에 실패하면 경로와 권한부터 확인하세요. 인계 후 녹화 목록과 재생을 확인하세요.
5. 암호를 비워 두면 같은 계정 설정에서 기존 암호를 유지합니다. 서버, KDC, 사용자나 Kerberos 인증 방식을 바꾸면 암호를 다시 입력하세요. AUTH_SYS로 돌아가려면 암호 삭제를 명시적으로 선택하세요. 기존 실행 세대와 백업에는 이전 설정이 남을 수 있으므로 상태 볼륨과 백업에 대한 접근을 제한하세요.

실제 NAS의 Kerberos 지원과 UID/GID 매핑은 장비 설정에 따라 다릅니다. [지원 조건과 네트워크 제한](https://github.com/integrated-recorder/storage.nfs/blob/v0.2.1/README.md)을 먼저 확인하세요.
