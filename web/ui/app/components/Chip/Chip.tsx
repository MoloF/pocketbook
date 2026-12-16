import styles from './Chip.module.css';

// ChipGroup picks one value of a short row: a sport, a group of markets, a
// filter of bets. Exactly one chip of the row is pressed.
export type ChipOption<T extends string> = { value: T; label: string };

export type ChipGroupProps<T extends string> = {
  label: string;
  options: ChipOption<T>[];
  selected: T;
  onSelect: (value: T) => void;
};

export function ChipGroup<T extends string>({ label, options, selected, onSelect }: ChipGroupProps<T>) {
  return (
    <div role="group" aria-label={label} className={styles.group}>
      {options.map((option) => (
        <button
          key={option.value}
          type="button"
          className={styles.chip}
          aria-pressed={option.value === selected}
          onClick={() => onSelect(option.value)}
        >
          {option.label}
        </button>
      ))}
    </div>
  );
}
