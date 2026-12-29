.PHONY: help build test clippy clippy-strict fmt fmt-fix check ci doc clean examples \
        e2e-local e2e-cifs e2e-nfs e2e-s3 e2e-network e2e-all \
        coverage audit-large arch-guard arch-guard-selftest harness-contract feature-matrix verify

help:
	@echo "data-mover-rs Makefile (Claude harness 稳定命令面)"
	@echo ""
	@echo "构建/检查："
	@echo "  build          cargo build --all-targets"
	@echo "  check          cargo check --all-targets"
	@echo "  examples       cargo build --examples"
	@echo "  doc            cargo doc --no-deps"
	@echo ""
	@echo "质量："
	@echo "  fmt            cargo fmt --all -- --check"
	@echo "  fmt-fix        cargo fmt --all"
	@echo "  clippy         lib 关键 deny + baseline，并检查 tests/examples"
	@echo "  test           cargo test --workspace --no-fail-fast"
	@echo "  coverage       cargo llvm-cov (需要 cargo-llvm-cov)"
	@echo ""
	@echo "Skill 矩阵："
	@echo "  e2e-local      本地 backend skill (无外部依赖, CI 跑这个)"
	@echo "  e2e-cifs       CIFS backend skill (需 .env)"
	@echo "  e2e-nfs        NFS backend skill (需 .env)"
	@echo "  e2e-s3         S3 backend skill (需 .env)"
	@echo "  e2e-network    跑全部网络 backend (cifs+nfs+s3)"
	@echo "  e2e-all        跑全部 e2e (含 local)"
	@echo "  audit-large    审大文件 (列 >800 行的 src/*.rs)"
	@echo "  arch-guard     模块依赖方向守卫 (~4s，GitHub CI 同款)"
	@echo "  arch-guard-selftest 守卫脚本自身单测 (~90s，改守卫时必跑)"
	@echo "  harness-contract Cargo example artifact selection (one tiny fixture build)"
	@echo ""
	@echo "组合："
	@echo "  ci             fmt + arch-guard + harness-contract + clippy + test + examples + e2e-local"
	@echo "  verify         ci + audit-large + arch-guard-selftest (commit 前自检)"

build:
	cargo build --all-targets

check:
	cargo check --all-targets

examples:
	cargo build --examples

doc:
	cargo doc --no-deps

fmt:
	cargo fmt --all -- --check

fmt-fix:
	cargo fmt --all

clippy:
	python3 .claude/skills/quality-clippy/scripts/run.py

clippy-strict:
	cargo +1.100.1 clippy --workspace --all-targets -- -D warnings

test:
	cargo test --workspace --no-fail-fast

coverage:
	cargo llvm-cov --workspace --html

e2e-local:
	python3 .claude/skills/e2e-local/scripts/run.py

e2e-cifs:
	python3 .claude/skills/e2e-cifs/scripts/run.py

e2e-nfs:
	python3 .claude/skills/e2e-nfs/scripts/run.py

e2e-s3:
	python3 .claude/skills/e2e-s3/scripts/run.py

e2e-network: e2e-cifs e2e-nfs e2e-s3

e2e-all: e2e-local e2e-network

audit-large:
	python3 .claude/skills/quality-large-file-audit/scripts/run.py

arch-guard:
	python3 tests/validate_architecture_dependencies.py .

# 每个用例复制整棵 src/ 重跑守卫，约 90s；只验证守卫逻辑，不验证代码，故不进 ci。
arch-guard-selftest:
	python3 -m unittest tests/test_architecture_dependencies.py

harness-contract:
	python3 -m unittest tests/test_cargo_examples.py tests/test_performance_baseline.py tests/test_lab_migration_paths.py tests/test_nfs40_contract.py tests/test_nfs41_contract.py tests/test_qos_lab.py tests/test_resume_lab.py tests/test_cross_backend_qos.py tests/test_local_qos_acceptance.py
	python3 -m unittest discover -s tests -p 'test_hdfs_memory*.py'
	python3 -m unittest discover -s tests/lab -p 'test_nfs_read_audit.py'
	python3 -m unittest discover -s tests/lab -p 'test_nfs_fault_rpc.py'

feature-matrix:
	python3 tests/feature_matrix.py

ci: fmt arch-guard harness-contract feature-matrix clippy test examples e2e-local

verify: ci audit-large arch-guard-selftest

clean:
	cargo clean
