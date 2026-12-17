// The text of the components of the design system, in Russian: the third
// exception of RULE-ENGLISH-IN-CODE. The words follow the design system:
// buttons start with a verb, statuses speak for the bet, and a refusal says
// what happened to the money.

export const ru = {
  odds: {
    rose: 'вырос',
    fell: 'снизился',
    suspended: 'Приём приостановлен',
    waiting: 'коэффициент загружается',
  },
  status: {
    accepted: 'Принята',
    won: 'Выиграла',
    lost: 'Проиграла',
    voided: 'Возврат',
    resettled: 'Пересчитана',
    live: 'Live',
  },
  market: {
    suspended: 'Приём приостановлен',
  },
  currency: {
    trigger: 'Счёт и валюта',
    list: 'Счета',
  },
  slip: {
    title: 'Купон',
    singles: 'Ординары',
    empty: 'Нажмите на коэффициент, чтобы добавить исход в купон.',
    remove: 'Убрать исход из купона',
    stakeOne: (currency: string) => `Сумма ставки, ${currency}`,
    stakeEach: (currency: string) => `Сумма на каждую ставку, ${currency}`,
    quick: 'Быстрые суммы',
    acceptHigher: 'Принимать ставку, если коэффициент вырос',
    total: 'Сумма ставок',
    payout: 'Возможная выплата',
    placeOne: 'Сделать ставку',
    placeMany: (count: number) => `Сделать ставки: ${count}`,
    placeAt: (odds: string) => `Поставить по ${odds}`,
    removeChanged: 'Убрать из купона',
    repeat: 'Повторить ставку',
    acceptedOne: 'Ставка принята',
    acceptedMany: 'Ставки приняты',
    reserved: 'Зарезервировано',
    available: 'Доступно',
    myBets: 'Мои ставки',
  },
  latch: {
    notSet: 'не ставилась',
  },
  // The names of the catalog, which the site and the back-office share.
  catalog: {
    match: (home: string, away: string) => `${home} — ${away}`,
    sports: { football: 'Футбол', ice_hockey: 'Хоккей' } as Record<string, string>,
    markets: {
      match_result: 'Исход матча',
      total: 'Тотал',
      handicap: 'Фора',
      exact_goals: 'Точное число голов',
      other: 'Рынок',
    } as Record<string, string>,
    selections: {
      home: '1',
      draw: 'X',
      away: '2',
      over: (line: string) => `Б ${line}`,
      under: (line: string) => `М ${line}`,
      overFull: (line: string) => `Больше ${line}`,
      underFull: (line: string) => `Меньше ${line}`,
      drawFull: 'Ничья',
      goals: (count: string) => `Голов: ${count}`,
    },
  },
} as const;
