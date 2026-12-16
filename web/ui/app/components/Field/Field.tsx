import { useId } from 'react';
import styles from './Field.module.css';

// Field is an input with its label above it and its error below. An amount
// takes a comma or a point and names its currency in the label, never in
// the input; the form checks it on sending, and the error goes away on the
// first change.
export type FieldProps = {
  label: string;
  value: string;
  onChange: (value: string) => void;
  error?: string;
  kind?: 'amount' | 'search' | 'text' | 'email' | 'password';
  autoComplete?: string;
  name?: string;
};

export function Field({ label, value, onChange, error, kind = 'text', autoComplete, name }: FieldProps) {
  const id = useId();
  const errorId = `${id}-error`;
  return (
    <div className={styles.field}>
      <label htmlFor={id} className={styles.label}>
        {label}
      </label>
      <input
        id={id}
        name={name}
        className={styles[kind === 'amount' ? 'amount' : kind === 'search' ? 'search' : 'input']}
        type={kind === 'amount' ? 'text' : kind}
        inputMode={kind === 'amount' ? 'decimal' : undefined}
        autoComplete={autoComplete}
        value={value}
        aria-invalid={error === undefined ? undefined : true}
        aria-describedby={error === undefined ? undefined : errorId}
        onChange={(event) => onChange(event.target.value)}
      />
      {error !== undefined && (
        <p id={errorId} role="alert" className={styles.error}>
          {error}
        </p>
      )}
    </div>
  );
}
