import { readAgain } from '@pocketbook/ui/bff';
import { currenciesOf, themes, type Brand, type BrandCurrency } from '@pocketbook/ui/brand';
import { BoButton, BoCheck, BoField, BoSelect, BoTable, Notice } from '@pocketbook/ui/components';
import { useState, type FormEvent } from 'react';
import { bodyOf, saveOutcome } from '../brand-form.ts';
import { ru } from '../i18n/ru.ts';
import { get, useLoad } from '../read.ts';
import { useScoped } from '../scope.ts';
import { bff, may, useStaff } from '../session.tsx';
import styles from '../backoffice.module.css';

// The staff's brand settings: everyone reads them, only admin writes them,
// from the version read. The theme is the name of a token palette; colours
// typed in here are outside the stage. Beside the form stand the public
// settings, as the site's guests get them by the domain.

export const meta = () => [{ title: ru.title(ru.brand.title) }];

type Result = { kind: 'info' | 'warning'; text: string };

export default function BrandSettings() {
  const { brand, role, brandChanged } = useStaff();
  const scoped = useScoped();
  const [draft, setDraft] = useState<Brand>(brand);
  const [result, setResult] = useState<Result | null>(null);
  const [busy, setBusy] = useState(false);
  const readOnly = !may.editBrand(role);
  const change = (fields: Partial<Brand>) => setDraft((was) => ({ ...was, ...fields }));
  const changeCurrency = (code: string, fields: Partial<BrandCurrency>) =>
    setDraft((was) => ({ ...was, currencies: (was.currencies ?? []).map((c) => (c.currency === code ? { ...c, ...fields } : c)) }));
  const makeDefault = (code: string) =>
    setDraft((was) => ({ ...was, currencies: (was.currencies ?? []).map((c) => ({ ...c, is_default: c.currency === code })) }));

  const reread = async () => {
    const answer = await readAgain(() => bff.request<Brand>(scoped('/admin/brand')));
    if (answer.status === 200 && answer.body !== null) {
      brandChanged(answer.body);
      setDraft(answer.body);
    }
  };

  const save = async (event: FormEvent) => {
    event.preventDefault();
    setBusy(true);
    const answer = await bff.request<Brand & { code?: string }>(scoped('/admin/brand'), { method: 'PUT', body: bodyOf(draft) });
    setBusy(false);
    if (answer.status === 200 && answer.body !== null) {
      brandChanged(answer.body);
      setDraft(answer.body);
      setResult({ kind: 'info', text: ru.brand.saved(answer.body.version ?? '0') });
      return;
    }
    const outcome = saveOutcome(answer.status, answer.body?.code);
    setResult({ kind: 'warning', text: outcome.text });
    if (outcome.reread) {
      await reread();
    }
  };

  return (
    <form onSubmit={(event) => void save(event)}>
      <header className={styles.head}>
        <h1 className={styles.title}>{ru.brand.title}</h1>
        {readOnly ? (
          <p className={styles.muted}>{ru.brand.readOnly}</p>
        ) : (
          <div className={styles.actions}>
            <BoButton onClick={() => setDraft(brand)}>{ru.brand.cancel}</BoButton>
            <BoButton primary type="submit" disabled={busy}>
              {ru.brand.save}
            </BoButton>
          </div>
        )}
      </header>
      {result !== null && (
        <Notice kind={result.kind} palette="bo">
          {result.text}
        </Notice>
      )}
      <div className={styles.fields}>
        <div className={styles.columns}>
          <section className={styles.card} aria-labelledby="brand-general">
            <h2 id="brand-general">{ru.brand.general}</h2>
            <BoField label={ru.brand.name} value={draft.name ?? ''} disabled={readOnly} onChange={(name) => change({ name })} />
            <BoField label={ru.brand.domain} value={draft.domain ?? ''} disabled={readOnly} onChange={(domain) => change({ domain })} />
            <BoField label={ru.brand.region} value={draft.region ?? ''} disabled={readOnly} onChange={(region) => change({ region })} />
            <BoField label={ru.brand.locale} value={draft.locale ?? ''} disabled={readOnly} onChange={(locale) => change({ locale })} />
            <BoField label={ru.brand.operator} value={draft.operator ?? ''} disabled={readOnly} onChange={(operator) => change({ operator })} />
            <BoField label={ru.brand.license} value={draft.license ?? ''} disabled={readOnly} onChange={(license) => change({ license })} />
            <BoCheck label={ru.brand.acceptHigher} checked={draft.accept_higher_odds === true} disabled={readOnly} onChange={(on) => change({ accept_higher_odds: on })} />
          </section>
          <section className={styles.card} aria-labelledby="brand-theme">
            <h2 id="brand-theme">{ru.brand.theme}</h2>
            <BoSelect
              label={ru.brand.theme}
              value={draft.theme ?? themes[0]}
              options={themes.map((value) => ({ value, label: ru.brand.themes[value] ?? value }))}
              disabled={readOnly}
              onChange={(theme) => change({ theme })}
            />
            <p className={styles.muted}>{ru.brand.preview}</p>
            <div className={styles.preview} data-theme={draft.theme ?? themes[0]}>
              <span className={styles.previewBrand}>{draft.name}</span>
              <span>{ru.brand.previewLine}</span>
            </div>
          </section>
        </div>
        <section className={styles.card} aria-labelledby="brand-currencies">
          <h2 id="brand-currencies">{ru.brand.currencies}</h2>
          <p className={styles.muted}>{ru.brand.currenciesNote}</p>
          <Currencies currencies={draft.currencies ?? []} readOnly={readOnly} onChange={changeCurrency} onDefault={makeDefault} />
        </section>
      </div>
      <PublicView key={brand.version ?? '0'} domain={brand.domain} />
    </form>
  );
}

function Currencies({
  currencies,
  readOnly,
  onChange,
  onDefault,
}: {
  currencies: BrandCurrency[];
  readOnly: boolean;
  onChange: (code: string, fields: Partial<BrandCurrency>) => void;
  onDefault: (code: string) => void;
}) {
  const columns = ru.brand.columns;
  return (
    <BoTable
      caption={ru.brand.currenciesCaption}
      rowHeader="currency"
      columns={[
        { key: 'currency', label: columns.currency },
        { key: 'decimals', label: columns.decimals },
        { key: 'min', label: columns.min },
        { key: 'max', label: columns.max },
        { key: 'enabled', label: columns.enabled },
        { key: 'default', label: columns.default },
      ]}
      rows={currencies.map((c) => ({
        key: c.currency,
        cells: {
          currency: c.currency,
          decimals: (
            <BoSelect
              hideLabel
              label={ru.brand.decimalsOf(c.currency)}
              value={decimalChoices[c.decimals ?? 0]}
              options={decimalChoices.map((value) => ({ value, label: value }))}
              disabled={readOnly}
              onChange={(value) => onChange(c.currency, { decimals: decimalChoices.indexOf(value) })}
            />
          ),
          min: (
            <BoField
              hideLabel
              inputMode="decimal"
              label={ru.brand.minOf(c.currency)}
              value={c.stake_min ?? ''}
              disabled={readOnly}
              onChange={(stake_min) => onChange(c.currency, { stake_min })}
            />
          ),
          max: (
            <BoField
              hideLabel
              inputMode="decimal"
              label={ru.brand.maxOf(c.currency)}
              value={c.stake_max ?? ''}
              disabled={readOnly}
              onChange={(stake_max) => onChange(c.currency, { stake_max })}
            />
          ),
          enabled: <BoCheck hideLabel label={ru.brand.enabledOf(c.currency)} checked={c.enabled === true} disabled={readOnly} onChange={(enabled) => onChange(c.currency, { enabled })} />,
          default: (
            <BoCheck
              hideLabel
              type="radio"
              name="default-currency"
              label={ru.brand.defaultOf(c.currency)}
              checked={c.is_default === true}
              disabled={readOnly}
              onChange={() => onDefault(c.currency)}
            />
          ),
        },
      }))}
    />
  );
}

// A currency has 0 to 18 digits after the point, as numeric(36,18) holds.
const decimalChoices = Array.from({ length: 19 }, (_, digits) => String(digits));

// PublicView shows the public settings a guest of the brand's site gets by
// its domain. Each new version mounts it, and so reads them, again.
function PublicView({ domain }: { domain?: string }) {
  const path = domain === undefined || domain === '' ? null : `/brands/by-domain/${encodeURIComponent(domain)}`;
  const answer = useLoad(path, (signal) => get<Brand>(path ?? '', signal)).data;
  const shown = answer?.status === 200 ? answer.body : null;
  return (
    <section className={styles.card} aria-labelledby="brand-public">
      <h2 id="brand-public">{ru.brand.public}</h2>
      <p className={styles.muted}>{ru.brand.publicNote}</p>
      {answer !== undefined && shown === null && <p>{answer.status === 404 ? ru.brand.publicNone : ru.common.loadFailed}</p>}
      {shown !== null && (
        <dl className={styles.details}>
          <dt>{ru.brand.name}</dt>
          <dd>{shown.name}</dd>
          <dt>{ru.brand.theme}</dt>
          <dd>{ru.brand.themes[shown.theme ?? ''] ?? shown.theme}</dd>
          <dt>{ru.brand.locale}</dt>
          <dd>{shown.locale}</dd>
          <dt>{ru.brand.publicCurrencies}</dt>
          <dd>
            <ul className={styles.list}>
              {currenciesOf(shown).map((c) => (
                <li key={c.currency}>
                  {c.currency}, {ru.brand.stakeRange(c.stake_min ?? '', c.stake_max ?? '')}
                </li>
              ))}
            </ul>
          </dd>
        </dl>
      )}
    </section>
  );
}
