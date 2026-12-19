from v4app import config


def test_model_credentials_come_from_explicit_local_file(tmp_path, monkeypatch):
    settings = tmp_path / '.env'
    settings.write_text('EASYCLI_BASE_URL=http://127.0.0.1:8317/v1\nEASYCLI_MODEL=test-model\nEASYCLI_API_KEY=fixture\n')
    monkeypatch.setattr(config, 'MODEL_ENV', settings)
    result = config.model_settings()
    assert result['model'] == 'test-model'
    assert result['api_key'] == 'fixture'


def test_missing_model_file_does_not_read_another_project(tmp_path, monkeypatch):
    monkeypatch.setattr(config, 'MODEL_ENV', tmp_path / 'missing.env')
    assert config.model_status()['configured'] is False
