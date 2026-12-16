import { useEffect, useRef, useState, type KeyboardEvent } from 'react';
import { ru } from '../../i18n/ru.ts';
import styles from './CurrencySelect.module.css';

// CurrencySelect picks the account, and so the currency, of the player: a
// list under a button of the header, made for ten currencies and more.
// Amounts are not converted: every currency is an account of its own. The
// balances come formatted by the page, with the digits of the currency in
// the settings of the brand.
export type Account = { code: string; balance: string };

export type CurrencySelectProps = {
  accounts: Account[];
  selected: string;
  onSelect: (code: string) => void;
};

export function CurrencySelect({ accounts, selected, onSelect }: CurrencySelectProps) {
  const [open, setOpen] = useState(false);
  const root = useRef<HTMLDivElement>(null);
  const trigger = useRef<HTMLButtonElement>(null);
  const options = useRef<(HTMLButtonElement | null)[]>([]);
  const current = accounts.find((account) => account.code === selected) ?? accounts[0];

  // A click outside the list closes it.
  useEffect(() => {
    if (!open) {
      return;
    }
    const close = (event: MouseEvent) => {
      if (!root.current?.contains(event.target as Node)) {
        setOpen(false);
      }
    };
    document.addEventListener('mousedown', close);
    options.current[Math.max(0, accounts.findIndex((account) => account.code === selected))]?.focus();
    return () => document.removeEventListener('mousedown', close);
  }, [open, accounts, selected]);

  const pick = (code: string) => {
    onSelect(code);
    setOpen(false);
    trigger.current?.focus();
  };

  // Esc closes the list, the arrows move between its rows.
  const onKey = (event: KeyboardEvent<HTMLDivElement>) => {
    if (event.key === 'Escape') {
      setOpen(false);
      trigger.current?.focus();
      return;
    }
    if (event.key !== 'ArrowDown' && event.key !== 'ArrowUp') {
      return;
    }
    event.preventDefault();
    const at = options.current.findIndex((option) => option === document.activeElement);
    const step = event.key === 'ArrowDown' ? 1 : -1;
    options.current[(at + step + accounts.length) % accounts.length]?.focus();
  };

  if (current === undefined) {
    return null;
  }
  return (
    <div ref={root} className={styles.root} onKeyDown={onKey}>
      <button
        ref={trigger}
        type="button"
        className={styles.trigger}
        aria-haspopup="listbox"
        aria-expanded={open}
        onClick={() => setOpen(!open)}
      >
        {/* The name of the button is its text, the visible part of it whole
            (WCAG 2.5.3): what it is, then the code and the balance. */}
        <span className="visually-hidden">{`${ru.currency.trigger}: `}</span>
        <span className={styles.code}>{current.code}</span> <span className={styles.balance}>{current.balance}</span>
        <svg aria-hidden="true" width="16" height="16" viewBox="0 0 24 24" className={styles.chevron}>
          <path d="M6 9l6 6 6-6" />
        </svg>
      </button>
      {open && (
        <div role="listbox" aria-label={ru.currency.list} className={styles.list}>
          {accounts.map((account, index) => (
            <button
              key={account.code}
              ref={(element) => {
                options.current[index] = element;
              }}
              type="button"
              role="option"
              aria-selected={account.code === current.code}
              className={styles.option}
              onClick={() => pick(account.code)}
            >
              <span>{account.code}</span>
              <span className={styles.optionBalance}>{account.balance}</span>
            </button>
          ))}
        </div>
      )}
    </div>
  );
}
