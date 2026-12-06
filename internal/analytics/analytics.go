package analytics

import (
	"math"
	"sync"
)

// Metric — структура входящего события
type Metric struct {
	Timestamp int64   `json:"timestamp"`
	CPU       float64 `json:"cpu"`
	RPS       float64 `json:"rps"`
}

// Analytics — движок аналитики
type Analytics struct {
	// mu — мьютекс для защиты данных от состояния гонки (race condition).
	// Так как HTTP-сервер обрабатывает запросы конкурентно (в разных горутинах),
	// а фоновая горутина читает из канала, нам нужно синхронизировать доступ.
	// RWMutex позволяет множеству читателей (GetStats) одновременно читать данные,
	// но блокирует всё, когда кто-то пишет (addValue).
	mu sync.RWMutex

	// window — кольцевой буфер (массив фиксированного размера),
	// который хранит последние N значений метрики (например, RPS).
	// Когда буфер заполняется, новые значения записываются поверх самых старых.
	// Это и есть "скользящее окно" (sliding window).
	window []float64

	// windowSize — максимальный размер окна (N).
	// Задается при инициализации через конфиг (по умолчанию 50).
	// Определяет, сколько последних событий мы учитываем при расчете статистики.
	windowSize int

	// threshold — порог Z-score для детекции аномалий.
	// Если отклонение текущего значения от среднего превышает этот порог
	// (в единицах стандартных отклонений σ), событие считается аномалией.
	// Стандартное значение: 2.0 (соответствует ~95% доверительному интервалу).
	threshold float64

	// index — текущая позиция указателя в кольцевом буфере.
	// Указывает, в какую ячейку массива `window` будет записано следующее значение.
	// После записи индекс увеличивается: (index + 1) % windowSize.
	index int

	// count — количество фактически накопленных событий в окне.
	// В начале работы сервиса окно пустое. Пока count < windowSize,
	// мы не можем считать полноценное среднее (иначе оно будет занижено нулями).
	// Как только count == windowSize, буфер считается заполненным.
	count int

	// avg — текущее значение скользящего среднего (Rolling Average).
	// Пересчитывается при каждом добавлении нового значения в окно.
	// Используется для сглаживания резких скачков и для расчета Z-score.
	avg float64

	// anomalies — счетчик обнаруженных аномалий.
	// Увеличивается на 1 каждый раз, когда новое значение отклоняется
	// от среднего более чем на threshold стандартных отклонений.
	// По этому счетчику в Prometheus/Grafana можно строить графики и алерты.
	anomalies int

	// MetricsCh — канал для передачи новых метрик от HTTP-сервера к движку аналитики.
	// HTTP-обработчик (горутина) просто пишет в этот канал и идет дальше,
	// не дожидаясь расчетов. Это обеспечивает высокую пропускную способность (RPS).
	// Фоновая горутина (processMetrics) читает из канала и обновляет статистику.
	MetricsCh chan Metric

	// warmupFraction — доля окна (от 0.0 до 1.0), после заполнения которой
	// начинается детекция аномалий.
	// Например, при windowSize=50 и warmupFraction=0.5 детекция начнется
	// после накопления 25 событий.
	// Это защищает от ложных срабатываний в начале работы сервиса,
	// когда статистика (среднее и стандартное отклонение) еще не стабильна
	// и может сильно колебаться из-за малой выборки.
	warmupFraction float64
}

// NewAnalytics создает новый экземпляр с заданным размером окна, порогом аномалии
// и размером буфера канала.
func NewAnalytics(windowSize int, threshold float64, channelSize int, warmupFraction float64) *Analytics {
	// Защита от некорректного конфига
	if windowSize <= 0 {
		windowSize = 50
	}
	if threshold <= 0 {
		threshold = 2.0
	}
	if channelSize <= 0 {
		channelSize = 10000
	}
	if warmupFraction <= 0 || warmupFraction > 1 {
		warmupFraction = 0.5
	}

	a := &Analytics{
		window:         make([]float64, windowSize),
		windowSize:     windowSize,
		threshold:      threshold,
		MetricsCh:      make(chan Metric, channelSize),
		warmupFraction: warmupFraction,
	}

	go a.processMetrics()
	return a
}

func (a *Analytics) processMetrics() {
	for metric := range a.MetricsCh {
		a.addValue(metric.RPS)
	}
}

func (a *Analytics) addValue(val float64) {
	a.mu.Lock()
	defer a.mu.Unlock()

	a.window[a.index] = val
	a.index = (a.index + 1) % a.windowSize

	if a.count < a.windowSize {
		a.count++
	}

	a.calcAverage()

	// Ждем заполнения обозначенной части окна для стабильной статистики
	if float64(a.count) > float64(a.windowSize)*a.warmupFraction {
		a.detectAnomaly(val)
	}
}

func (a *Analytics) calcAverage() {
	sum := 0.0
	for i := 0; i < a.count; i++ {
		sum += a.window[i]
	}
	a.avg = sum / float64(a.count)
}

func (a *Analytics) detectAnomaly(currentVal float64) {
	sumSq := 0.0
	for i := 0; i < a.count; i++ {
		diff := a.window[i] - a.avg
		sumSq += diff * diff
	}

	variance := sumSq / float64(a.count)
	stdDev := math.Sqrt(variance)

	if stdDev == 0 {
		return
	}

	zScore := math.Abs(currentVal-a.avg) / stdDev

	// Используем порог из конфига.
	if zScore > a.threshold {
		a.anomalies++
	}
}

func (a *Analytics) GetStats() (avg float64, anomalies int, count int) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.avg, a.anomalies, a.count
}
