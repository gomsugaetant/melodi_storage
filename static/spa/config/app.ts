/**
 * SPA de configuration du connecteur Melodi Storage Server (/admin/melodi_storage_server).
 * Utilise exclusivement `window.melodi.api` et `window.melodi.errorTracker`.
 */

interface StorageServerConfigData {
  endpoint?: string;
  public_endpoint?: string;
  bucket?: string;
  region?: string;
  root_prefix?: string;
  access_key?: string;
  has_secret_key?: boolean;
  upload_mode?: string;
  download_mode?: string;
  presign_expires_seconds?: number;
  verify_ssl?: boolean;
}

interface StorageServerTestResult {
  success?: boolean;
  message?: string;
  ping_ms?: number;
}

interface MelodiApiResponse<T = Record<string, unknown>> {
  success?: boolean;
  message?: string;
  error?: string;
  data?: T;
}

interface MelodiGlobal {
  api: {
    get<T = Record<string, unknown>>(url: string, opts?: Record<string, unknown>): Promise<MelodiApiResponse<T>>;
    post<T = Record<string, unknown>>(
      url: string,
      body: Record<string, unknown>,
      opts?: Record<string, unknown>,
    ): Promise<MelodiApiResponse<T>>;
  };
  errorTracker?: {
    captureException(err: unknown, context?: Record<string, unknown>): void;
  };
}

function getMelodi(): MelodiGlobal | undefined {
  return (window as unknown as { melodi?: MelodiGlobal }).melodi;
}

function extractApiError(err: unknown, fallback: string): string {
  const e = err as { data?: { error?: string }; message?: string } | null;
  return e?.data?.error || e?.message || fallback;
}

function initMelodiStorageServerConfig(): void {
  const root = document.getElementById('melodi-storage-server-config-root');
  if (!root) return;

  const form = document.getElementById('mss-config-form') as HTMLFormElement | null;
  const feedback = document.getElementById('mss-feedback');
  const btnSave = document.getElementById('mss-btn-save') as HTMLButtonElement | null;
  const btnTest = document.getElementById('mss-btn-test') as HTMLButtonElement | null;
  const secretStatus = document.getElementById('mss-secret-status');

  const elEndpoint = document.getElementById('mss-endpoint') as HTMLInputElement | null;
  const elPublicEndpoint = document.getElementById('mss-public-endpoint') as HTMLInputElement | null;
  const elBucket = document.getElementById('mss-bucket') as HTMLInputElement | null;
  const elRegion = document.getElementById('mss-region') as HTMLInputElement | null;
  const elRootPrefix = document.getElementById('mss-root-prefix') as HTMLInputElement | null;
  const elAccessKey = document.getElementById('mss-access-key') as HTMLInputElement | null;
  const elSecretKey = document.getElementById('mss-secret-key') as HTMLInputElement | null;
  const elUploadMode = document.getElementById('mss-upload-mode') as HTMLSelectElement | null;
  const elDownloadMode = document.getElementById('mss-download-mode') as HTMLSelectElement | null;
  const elPresignExpires = document.getElementById('mss-presign-expires') as HTMLInputElement | null;
  const elVerifySsl = document.getElementById('mss-verify-ssl') as HTMLInputElement | null;
  const elAutoCreate = document.getElementById('mss-auto-create-bucket') as HTMLInputElement | null;

  const showFeedback = (ok: boolean, msg: string): void => {
    if (!feedback) return;
    feedback.className = `ds-alert ${ok ? 'ds-alert-success' : 'ds-alert-danger'} mb-3 small`;
    feedback.textContent = msg;
  };

  const captureError = (err: unknown, code: string): void => {
    getMelodi()?.errorTracker?.captureException(err, { module: 'melodi_storage_server', error_code: code });
  };

  const readPayload = (): Record<string, unknown> => ({
    endpoint: elEndpoint?.value.trim() || '',
    public_endpoint: elPublicEndpoint?.value.trim() || '',
    bucket: elBucket?.value.trim() || '',
    region: elRegion?.value.trim() || 'us-east-1',
    root_prefix: elRootPrefix?.value.trim() || '',
    access_key: elAccessKey?.value.trim() || '',
    secret_key: elSecretKey?.value.trim() || '',
    upload_mode: elUploadMode?.value || 'presigned_put',
    download_mode: elDownloadMode?.value || 'presigned_url',
    presign_expires_seconds: Number(elPresignExpires?.value || 900),
    verify_ssl: Boolean(elVerifySsl?.checked),
    create_bucket_if_missing: Boolean(elAutoCreate?.checked),
  });

  const loadConfig = async (): Promise<void> => {
    const melodi = getMelodi();
    if (!melodi?.api) return;
    try {
      const res = await melodi.api.get<StorageServerConfigData>('/api/melodi_storage_server/config', {
        notifyOnError: false,
      });
      const d: StorageServerConfigData = res?.data || (res as StorageServerConfigData) || {};
      if (elEndpoint) elEndpoint.value = d.endpoint || 'http://127.0.0.1:9000';
      if (elPublicEndpoint) elPublicEndpoint.value = d.public_endpoint || '';
      if (elBucket) elBucket.value = d.bucket || 'melodi';
      if (elRegion) elRegion.value = d.region || 'us-east-1';
      if (elRootPrefix) elRootPrefix.value = d.root_prefix || '';
      if (elAccessKey) elAccessKey.value = d.access_key || '';
      if (elUploadMode) elUploadMode.value = d.upload_mode || 'presigned_put';
      if (elDownloadMode) elDownloadMode.value = d.download_mode || 'presigned_url';
      if (elPresignExpires) elPresignExpires.value = String(d.presign_expires_seconds || 900);
      if (elVerifySsl) elVerifySsl.checked = d.verify_ssl !== false;
      if (secretStatus) {
        secretStatus.textContent = d.has_secret_key
          ? 'Une clé secrète est déjà enregistrée (laissez vide pour la conserver).'
          : 'Aucune clé secrète enregistrée pour le moment.';
      }
    } catch (err: unknown) {
      captureError(err, 'melodi_storage_server.ui.load_config_failed');
      showFeedback(false, extractApiError(err, 'Impossible de charger la configuration.'));
    }
  };

  form?.addEventListener('submit', async (ev) => {
    ev.preventDefault();
    const melodi = getMelodi();
    if (!melodi?.api) return;
    if (btnSave) btnSave.disabled = true;
    try {
      const res = await melodi.api.post('/api/melodi_storage_server/config', readPayload(), {
        notifyOnError: false,
      });
      if (elSecretKey) elSecretKey.value = '';
      showFeedback(true, res?.message || 'Configuration enregistrée avec succès.');
      await loadConfig();
    } catch (err: unknown) {
      captureError(err, 'melodi_storage_server.ui.save_config_failed');
      showFeedback(false, extractApiError(err, 'Erreur lors de la sauvegarde.'));
    } finally {
      if (btnSave) btnSave.disabled = false;
    }
  });

  btnTest?.addEventListener('click', async () => {
    const melodi = getMelodi();
    if (!melodi?.api) return;
    if (btnTest) btnTest.disabled = true;
    try {
      const res = await melodi.api.post<StorageServerTestResult>(
        '/api/melodi_storage_server/test-connection',
        readPayload(),
        { notifyOnError: false },
      );
      const data: StorageServerTestResult = res?.data || {};
      const ok = Boolean(res?.success || data.success);
      const ping = data.ping_ms !== undefined ? ` (${data.ping_ms} ms)` : '';
      showFeedback(ok, `${data.message || res?.message || (ok ? 'Connexion OK' : 'Échec')}${ping}`);
    } catch (err: unknown) {
      captureError(err, 'melodi_storage_server.ui.test_connection_failed');
      showFeedback(false, extractApiError(err, 'Échec du test de connexion.'));
    } finally {
      if (btnTest) btnTest.disabled = false;
    }
  });

  void loadConfig();
}

if (document.readyState === 'loading') {
  document.addEventListener('DOMContentLoaded', initMelodiStorageServerConfig);
} else {
  initMelodiStorageServerConfig();
}
