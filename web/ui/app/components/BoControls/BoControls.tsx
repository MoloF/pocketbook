import { useId, type ReactNode } from 'react';
import styles from './BoControls.module.css';

// The controls of the back-office in its light palette: a button — one
// primary per block —, a field and a select with their labels above, and a
// checkbox or a radio with its label beside it. Inside a table a control
// names its column and row to a screen reader only (hideLabel).
export function BoButton({
  primary = false,
  type = 'button',
  disabled,
  onClick,
  children,
}: {
  primary?: boolean;
  type?: 'button' | 'submit';
  disabled?: boolean;
  onClick?: () => void;
  children: ReactNode;
}) {
  return (
    <button type={type} className={primary ? styles.primary : styles.secondary} disabled={disabled} onClick={onClick}>
      {children}
    </button>
  );
}

export function BoField({
  label,
  value,
  onChange,
  type = 'text',
  inputMode,
  hideLabel = false,
  disabled,
}: {
  label: string;
  value: string;
  onChange: (value: string) => void;
  type?: 'text' | 'email' | 'search';
  inputMode?: 'decimal' | 'numeric';
  hideLabel?: boolean;
  disabled?: boolean;
}) {
  const id = useId();
  return (
    <div className={styles.field}>
      <label htmlFor={id} className={hideLabel ? 'visually-hidden' : styles.label}>
        {label}
      </label>
      <input
        id={id}
        type={type}
        inputMode={inputMode}
        className={styles.input}
        value={value}
        disabled={disabled}
        onChange={(event) => onChange(event.target.value)}
      />
    </div>
  );
}

export function BoSelect({
  label,
  value,
  options,
  onChange,
  hideLabel = false,
  disabled,
}: {
  label: string;
  value: string;
  options: { value: string; label: string }[];
  onChange: (value: string) => void;
  hideLabel?: boolean;
  disabled?: boolean;
}) {
  const id = useId();
  return (
    <div className={styles.field}>
      <label htmlFor={id} className={hideLabel ? 'visually-hidden' : styles.label}>
        {label}
      </label>
      <select id={id} className={styles.input} value={value} disabled={disabled} onChange={(event) => onChange(event.target.value)}>
        {options.map((option) => (
          <option key={option.value} value={option.value}>
            {option.label}
          </option>
        ))}
      </select>
    </div>
  );
}

// BoCheck is a checkbox, or a radio of a group by its name. The whole label
// takes the press, so the target is 44 px high whatever the box.
export function BoCheck({
  label,
  checked,
  onChange,
  type = 'checkbox',
  name,
  hideLabel = false,
  disabled,
}: {
  label: string;
  checked: boolean;
  onChange: (checked: boolean) => void;
  type?: 'checkbox' | 'radio';
  name?: string;
  hideLabel?: boolean;
  disabled?: boolean;
}) {
  return (
    <label className={styles.check}>
      <input type={type} name={name} className={styles.box} checked={checked} disabled={disabled} onChange={(event) => onChange(event.target.checked)} />
      <span className={hideLabel ? 'visually-hidden' : undefined}>{label}</span>
    </label>
  );
}
