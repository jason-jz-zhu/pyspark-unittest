# Makefile for pyspark-unittest
# Common development and maintenance tasks

.PHONY: help install install-dev test test-unit test-integration test-performance
.PHONY: lint format type-check coverage clean build upload upload-test docs
.PHONY: tox-all tox-clean

# Default target
help:
	@echo "Available targets:"
	@echo "  help              Show this help message"
	@echo ""
	@echo "Development:"
	@echo "  install           Install package in development mode"
	@echo "  install-dev       Install with development dependencies"
	@echo "  install-all       Install with all optional dependencies"
	@echo ""
	@echo "Testing:"
	@echo "  test              Run all tests"
	@echo "  test-unit         Run unit tests only"
	@echo "  test-integration  Run integration tests only"
	@echo "  test-performance  Run performance tests only"
	@echo "  test-coverage     Run tests with coverage reporting"
	@echo ""
	@echo "Code Quality:"
	@echo "  lint              Run linting (flake8)"
	@echo "  format            Check code formatting (black + isort)"
	@echo "  format-fix        Fix code formatting"
	@echo "  type-check        Run type checking (mypy)"
	@echo ""
	@echo "Tox (Multi-Python Testing):"
	@echo "  tox-all           Run tests on all Python versions"
	@echo "  tox-clean         Clean tox environments"
	@echo ""
	@echo "Documentation:"
	@echo "  docs              Build documentation"
	@echo ""
	@echo "Distribution:"
	@echo "  build             Build package"
	@echo "  upload-test       Upload to Test PyPI"
	@echo "  upload            Upload to PyPI"
	@echo ""
	@echo "Maintenance:"
	@echo "  clean             Clean build artifacts"
	@echo "  clean-all         Deep clean (including tox)"

# Installation targets
install:
	pip install -e .

install-dev:
	pip install -e .[dev]

install-all:
	pip install -e .[all]

# Testing targets
test:
	pytest tests/ -v

test-unit:
	pytest tests/ -v -m unit

test-integration:
	pytest tests/ -v -m integration

test-performance:
	pytest tests/ -v -m performance

test-coverage:
	pytest tests/ -v --cov=pyspark_unittest --cov-report=html --cov-report=term

# Code quality targets
lint:
	flake8 src/ tests/ examples/

format:
	@echo "Checking formatting..."
	black --check src/ tests/ examples/
	isort --check-only src/ tests/ examples/

format-fix:
	@echo "Fixing formatting..."
	black src/ tests/ examples/
	isort src/ tests/ examples/

type-check:
	mypy src/pyspark_unittest/

# Tox targets
tox-all:
	tox

tox-clean:
	tox -e clean

# Documentation targets
docs:
	@echo "Building documentation..."
	@echo "Note: This requires sphinx to be installed"
	sphinx-build -b html docs docs/_build/html

# Distribution targets
build:
	@echo "Building package..."
	python -m build
	@echo "Checking package..."
	twine check dist/*

upload-test: build
	@echo "Uploading to Test PyPI..."
	@echo "Make sure you have set TWINE_USERNAME and TWINE_PASSWORD or use tokens"
	twine upload --repository testpypi dist/*

upload: build
	@echo "Uploading to PyPI..."
	@echo "Make sure you have set TWINE_USERNAME and TWINE_PASSWORD or use tokens"
	twine upload dist/*

# Maintenance targets
clean:
	@echo "Cleaning build artifacts..."
	rm -rf build/
	rm -rf dist/
	rm -rf .pytest_cache/
	rm -rf .coverage
	rm -rf htmlcov/
	rm -rf src/*.egg-info/
	find . -name "*.pyc" -delete
	find . -name "__pycache__" -type d -exec rm -rf {} +

clean-all: clean
	@echo "Deep cleaning..."
	rm -rf .tox/

# Continuous Integration targets (used by CI systems)
ci-test:
	pytest tests/ -v --cov=pyspark_unittest --cov-report=xml --junit-xml=test-results.xml

ci-quality:
	flake8 src/ tests/ examples/
	black --check src/ tests/ examples/
	mypy src/pyspark_unittest/

# Release helper
release-check:
	@echo "Pre-release checklist:"
	@echo "1. Update CHANGELOG.md"
	@echo "2. Update version in pyproject.toml"
	@echo "3. Run: make test"
	@echo "4. Run: make lint"
	@echo "5. Run: make type-check"
	@echo "6. Run: make build"
	@echo "7. Commit changes"
	@echo "8. Create git tag: git tag v<version>"
	@echo "9. Push tag: git push origin v<version>"