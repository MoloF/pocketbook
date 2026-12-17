import type { ReactNode } from 'react';
import styles from './BoTable.module.css';

// BoTable is a table of the back-office: bets, entries, the currencies of a
// brand. The cell that names its row is a header of the row; numbers,
// amounts and odds stand at the right edge; the total goes into the foot.
// A player is shown by a masked id only, never by name or email.
export type BoColumn = { key: string; label: string; numeric?: boolean };
export type BoRow = { key: string; cells: Record<string, ReactNode>; selected?: boolean };

export type BoTableProps = {
  caption: string;
  columns: BoColumn[];
  rows: BoRow[];
  // The column that names a row.
  rowHeader: string;
  foot?: Record<string, ReactNode>;
};

export function BoTable({ caption, columns, rows, rowHeader, foot }: BoTableProps) {
  const cell = (column: BoColumn, content: ReactNode, key: string) =>
    column.key === rowHeader ? (
      <th key={key} scope="row" className={styles.cell}>
        {content}
      </th>
    ) : (
      <td key={key} className={column.numeric === true ? styles.number : styles.cell}>
        {content}
      </td>
    );
  // The card scrolls a wide table on a narrow screen. It takes the focus
  // itself, so the keyboard scrolls it even when nothing inside is
  // focusable, such as a form a role may only read.
  return (
    <div className={styles.card} role="region" aria-label={caption} tabIndex={0}>
      <table className={styles.table}>
        <caption className="visually-hidden">{caption}</caption>
        <thead>
          <tr>
            {columns.map((column) => (
              <th key={column.key} scope="col" className={column.numeric === true ? styles.headNumber : styles.head}>
                {column.label}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((row) => (
            <tr key={row.key} className={row.selected === true ? styles.selected : undefined}>
              {columns.map((column) => cell(column, row.cells[column.key], column.key))}
            </tr>
          ))}
        </tbody>
        {foot !== undefined && (
          <tfoot>
            <tr>{columns.map((column) => cell(column, foot[column.key], column.key))}</tr>
          </tfoot>
        )}
      </table>
    </div>
  );
}
