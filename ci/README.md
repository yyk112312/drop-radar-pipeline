# CI 정의

`github-actions.yml`은 GitHub Actions 워크플로입니다. 활성화하려면 저장소에 아래 경로로 복사해 커밋하면 됩니다.

```bash
mkdir -p .github/workflows
cp ci/github-actions.yml .github/workflows/ci.yml
git add .github/workflows/ci.yml
git commit -m "ci: enable GitHub Actions workflow"
git push
```

`.github/workflows/` 아래 파일은 GitHub App 토큰에 `workflows` 쓰기 권한이 없으면 push가 거부되기 때문에,
초기 업로드 때는 이 폴더에 두고 일반 파일로 커밋했습니다. GitHub 웹 UI에서 파일을 직접 만들어도 됩니다
(내용은 `github-actions.yml` 그대로).

이 워크플로가 하는 일:

1. `pytest -m "not integration"` — 단위 테스트(키 규칙·매처·품질 게이트·수집 멱등성)
2. `python run_pipeline.py --mode demo` — 전체 파이프라인 실행
3. `pytest -m integration` — dbt 모델 + product_key 파이썬↔SQL 일치 검증
4. 고장 주입(`--fault row_drop`) 시 **exit 2로 차단되는지** 확인
5. marts 행 수 확인 + 실행 산출물(`data/quality/**`, `data/logs/*`) artifact 업로드
