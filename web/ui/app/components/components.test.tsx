import { cleanup, fireEvent, render, screen } from '@testing-library/react';
import { afterEach, describe, expect, test, vi } from 'vitest';
import { BetSlip, type SlipPick } from './BetSlip/BetSlip.tsx';
import { OddsButton } from './OddsButton/OddsButton.tsx';
import { StatusBadge } from './StatusBadge/StatusBadge.tsx';

afterEach(cleanup);

describe('OddsButton', () => {
  test('without odds it is a blank that cannot be pressed and shows no number', () => {
    const { container } = render(<OddsButton label="1" />);
    const button = screen.getByRole('button');
    expect(button).toHaveProperty('disabled', true);
    expect(container.textContent).not.toMatch(/\d\.\d/);
  });

  test('with odds it shows two digits and its state', () => {
    const onClick = vi.fn();
    render(<OddsButton label="X" price="3.2" selected trend="up" onClick={onClick} />);
    const button = screen.getByRole('button', { pressed: true });
    expect(button.textContent).toContain('3.20');
    expect(screen.getByRole('img', { name: 'вырос' })).toBeDefined();
    fireEvent.click(button);
    expect(onClick).toHaveBeenCalledOnce();
  });

  test('a suspended market shows the lock and takes no press', () => {
    render(<OddsButton label="2" price="1.5" suspended />);
    expect(screen.getByRole('button')).toHaveProperty('disabled', true);
    expect(screen.getByRole('img', { name: 'Приём приостановлен' })).toBeDefined();
  });
});

describe('StatusBadge', () => {
  test.each([
    { status: 'accepted', text: 'Принята' },
    { status: 'won', text: 'Выиграла' },
    { status: 'lost', text: 'Проиграла' },
    { status: 'voided', text: 'Возврат' },
    { status: 'resettled', text: 'Пересчитана' },
  ] as const)('$status reads $text', ({ status, text }) => {
    render(<StatusBadge status={status} />);
    expect(screen.getByText(text)).toBeDefined();
  });
});

describe('BetSlip', () => {
  const pick: SlipPick = { key: 's1', event: 'Ostrand — Varnholm', name: 'Победа: Ostrand', price: '1.95' };
  const props = {
    picks: [pick],
    onRemove: () => {},
    currency: 'EUR',
    stake: '10',
    onStake: () => {},
    quick: ['5', '10', '50'],
    acceptHigher: true,
    onAcceptHigher: () => {},
    total: '10,00 €',
    payout: '19,50 €',
    busy: false,
    onPlace: () => {},
    onPlaceChanged: () => {},
    myBetsHref: '/bets',
  };

  test('an empty slip asks for a selection', () => {
    render(<BetSlip {...props} picks={[]} />);
    expect(screen.getByText('Нажмите на коэффициент, чтобы добавить исход в купон.')).toBeDefined();
  });

  test('the button is locked while the answer is awaited', () => {
    render(<BetSlip {...props} busy />);
    expect(screen.getByRole('button', { name: 'Сделать ставку' })).toHaveProperty('disabled', true);
  });

  test('changed odds show the old ones struck out and wait for the player', () => {
    render(<BetSlip {...props} picks={[{ ...pick, oldPrice: '2.1' }]} notice="Коэффициент изменился, ставка не принята. Деньги не списаны." changed={{ key: 's1', price: '1.95' }} />);
    expect(screen.getByRole('alert').textContent).toContain('Деньги не списаны');
    expect(screen.getByText('2.10').tagName).toBe('S');
    expect(screen.getByRole('button', { name: 'Поставить по 1.95' })).toBeDefined();
    expect(screen.getByRole('button', { name: 'Убрать из купона' })).toBeDefined();
  });

  test('an accepted bet shows what is reserved and what is left', () => {
    render(<BetSlip {...props} accepted={{ count: 1, reserved: '10,00 €', available: '90,00 €' }} />);
    expect(screen.getByRole('status').textContent).toContain('Ставка принята');
    expect(screen.getByText('90,00 €')).toBeDefined();
  });
});

describe('CurrencySelect', () => {
  // WCAG 2.5.3: the name of the button holds its visible text as it is.
  test('the name of the trigger holds its visible code and balance', async () => {
    const { CurrencySelect } = await import('./CurrencySelect/CurrencySelect.tsx');
    render(<CurrencySelect accounts={[{ code: 'USD', balance: 'US$100.00' }]} selected="USD" onSelect={() => {}} />);
    const trigger = screen.getByRole('button', { expanded: false });
    expect(trigger.getAttribute('aria-label')).toBeNull();
    expect(trigger.textContent).toBe('Счёт и валюта: USD US$100.00');
  });
});

describe('StatusBadge in the back-office', () => {
  test('keeps the words and takes the back-office palette', () => {
    const { container } = render(<StatusBadge status="won" palette="bo" />);
    const badge = container.firstElementChild as HTMLElement;
    expect(badge.textContent).toBe('Выиграла');
    expect(badge.className.split(' ')).toHaveLength(2);
  });
});

describe('BoControls', () => {
  test('a field with a hidden label is still named by it', async () => {
    const { BoField } = await import('./BoControls/BoControls.tsx');
    const onChange = vi.fn();
    render(<BoField label="Мин. ставка, USD" hideLabel value="1" onChange={onChange} inputMode="decimal" />);
    const input = screen.getByRole('textbox', { name: 'Мин. ставка, USD' });
    fireEvent.change(input, { target: { value: '2' } });
    expect(onChange).toHaveBeenCalledWith('2');
  });

  test('a radio of a group reports its choice', async () => {
    const { BoCheck } = await import('./BoControls/BoControls.tsx');
    const onChange = vi.fn();
    render(<BoCheck type="radio" name="default" label="USD по умолчанию" checked={false} onChange={onChange} />);
    fireEvent.click(screen.getByRole('radio', { name: 'USD по умолчанию' }));
    expect(onChange).toHaveBeenCalledWith(true);
  });
});
