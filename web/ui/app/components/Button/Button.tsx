import type { ReactNode } from 'react';
import styles from './Button.module.css';

// Button is an action: one primary per screen or block, the others
// secondary; cta is the main button of the bet slip, as wide as its block.
// The text starts with a verb.
export type ButtonProps = {
  variant?: 'primary' | 'secondary' | 'cta';
  type?: 'button' | 'submit';
  disabled?: boolean;
  onClick?: () => void;
  'aria-label'?: string;
  children: ReactNode;
};

export function Button({ variant = 'secondary', type = 'button', disabled, onClick, children, ...aria }: ButtonProps) {
  return (
    <button type={type} className={styles[variant]} disabled={disabled} onClick={onClick} aria-label={aria['aria-label']}>
      {children}
    </button>
  );
}
