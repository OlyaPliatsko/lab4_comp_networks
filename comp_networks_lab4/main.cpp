#include <iostream>
#include <vector>
#include <string>
#include <pthread.h>
#include <unistd.h>
#include <semaphore.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <cstring>
#include <sstream>

using namespace std;

struct Task {
    int i;
    int j;
};

struct SharedData {
    vector<double> polyA;
    vector<double> polyB;
    vector<double> result;

    int pipefd[2];

    pthread_mutex_t readMutex;
    pthread_mutex_t resultMutex;

    sem_t* startSemaphore;
    string semaphoreName;

    int workerCount;
};

struct ThreadArgs {
    SharedData* shared;
    int workerId;
};

void printPolynomial(const vector<double>& poly, const string& name) {
    cout << name << "(x) = ";
    bool first = true;

    for (int i = static_cast<int>(poly.size()) - 1; i >= 0; --i) {
        double c = poly[i];

        if (c == 0) {
            continue;
        }

        if (!first) {
            if (c > 0) {
                cout << " + ";
            } else {
                cout << " - ";
                c = -c;
            }
        } else {
            if (c < 0) {
                cout << "-";
                c = -c;
            }
            first = false;
        }

        if (!(c == 1 && i != 0)) {
            cout << c;
        }

        if (i > 0) {
            cout << "x";
            if (i > 1) {
                cout << "^" << i;
            }
        }
    }

    if (first) {
        cout << "0";
    }

    cout << endl;
}

void* delegatorThread(void* arg) {
    SharedData* shared = static_cast<SharedData*>(arg);

    cout << "\n[Делегуючий потік] Почав формування задач..." << endl;

    for (int i = 0; i < static_cast<int>(shared->polyA.size()); ++i) {
        for (int j = 0; j < static_cast<int>(shared->polyB.size()); ++j) {
            Task task;
            task.i = i;
            task.j = j;

            ssize_t written = write(shared->pipefd[1], &task, sizeof(Task));
            if (written != sizeof(Task)) {
                cerr << "[Делегуючий потік] Помилка запису в pipe." << endl;
            }
        }
    }

    close(shared->pipefd[1]);

    cout << "[Делегуючий потік] Усі задачі сформовано." << endl;
    cout << "[Делегуючий потік] Завершив роботу. Дозволяю старт робочим потокам..." << endl;

    for (int k = 0; k < shared->workerCount; ++k) {
        sem_post(shared->startSemaphore);
    }

    return nullptr;
}

void* workerThread(void* arg) {
    ThreadArgs* args = static_cast<ThreadArgs*>(arg);
    SharedData* shared = args->shared;
    int workerId = args->workerId;

    cout << "[Робочий потік " << workerId << "] Створений і очікує сигнал старту..." << endl;

    sem_wait(shared->startSemaphore);

    cout << "[Робочий потік " << workerId << "] Отримав дозвіл на старт." << endl;

    while (true) {
        Task task;

        pthread_mutex_lock(&shared->readMutex);
        ssize_t bytesRead = read(shared->pipefd[0], &task, sizeof(Task));
        pthread_mutex_unlock(&shared->readMutex);

        if (bytesRead == 0) {
            break;
        }

        if (bytesRead != sizeof(Task)) {
            cerr << "[Робочий потік " << workerId << "] Помилка читання з pipe." << endl;
            continue;
        }

        double partialValue = shared->polyA[task.i] * shared->polyB[task.j];
        int resultIndex = task.i + task.j;

        pthread_mutex_lock(&shared->resultMutex);
        shared->result[resultIndex] += partialValue;
        pthread_mutex_unlock(&shared->resultMutex);

        cout << "[Робочий потік " << workerId << "] "
             << "a[" << task.i << "] * b[" << task.j << "] = "
             << shared->polyA[task.i] << " * " << shared->polyB[task.j]
             << " -> додаю до result[" << resultIndex << "]" << endl;
    }

    cout << "[Робочий потік " << workerId << "] Завершив роботу." << endl;
    return nullptr;
}

int main() {
    ios::sync_with_stdio(false);
    cin.tie(nullptr);

    SharedData shared;
    
    int degreeA;
    int degreeB;

    cout << "Введіть степінь першого многочлена: ";
    cin >> degreeA;

    shared.polyA.resize(degreeA + 1);
    cout << "Введіть коефіцієнти першого многочлена від x^0 до x^" << degreeA << ":\n";
    for (int i = 0; i <= degreeA; ++i) {
        cout << "a[" << i << "] = ";
        cin >> shared.polyA[i];
    }

    cout << "\nВведіть степінь другого многочлена: ";
    cin >> degreeB;

    shared.polyB.resize(degreeB + 1);
    cout << "Введіть коефіцієнти другого многочлена від x^0 до x^" << degreeB << ":\n";
    for (int i = 0; i <= degreeB; ++i) {
        cout << "b[" << i << "] = ";
        cin >> shared.polyB[i];
    }

    cout << "\nВведіть кількість робочих потоків: ";
    cin >> shared.workerCount;

    if (shared.workerCount <= 0) {
        cerr << "Кількість потоків має бути додатною." << endl;
        return 1;
    }

    shared.result.assign(shared.polyA.size() + shared.polyB.size() - 1, 0.0);

    printPolynomial(shared.polyA, "A");
    printPolynomial(shared.polyB, "B");

    if (pipe(shared.pipefd) == -1) {
        perror("Помилка створення pipe");
        return 1;
    }

    pthread_mutex_init(&shared.readMutex, nullptr);
    pthread_mutex_init(&shared.resultMutex, nullptr);

    {
        stringstream ss;
        ss << "/lab4_start_sem_" << getpid();
        shared.semaphoreName = ss.str();
    }

    sem_unlink(shared.semaphoreName.c_str());
    shared.startSemaphore = sem_open(shared.semaphoreName.c_str(), O_CREAT | O_EXCL, 0644, 0);

    if (shared.startSemaphore == SEM_FAILED) {
        perror("Помилка створення semaphore");
        close(shared.pipefd[0]);
        close(shared.pipefd[1]);
        return 1;
    }

    pthread_t delegator;
    vector<pthread_t> workers(shared.workerCount);
    vector<ThreadArgs> workerArgs(shared.workerCount);

    for (int i = 0; i < shared.workerCount; ++i) {
        workerArgs[i].shared = &shared;
        workerArgs[i].workerId = i + 1;

        if (pthread_create(&workers[i], nullptr, workerThread, &workerArgs[i]) != 0) {
            cerr << "Помилка створення робочого потоку " << i + 1 << endl;
            return 1;
        }
    }

    if (pthread_create(&delegator, nullptr, delegatorThread, &shared) != 0) {
        cerr << "Помилка створення делегуючого потоку." << endl;
        return 1;
    }

    pthread_join(delegator, nullptr);

    for (int i = 0; i < shared.workerCount; ++i) {
        pthread_join(workers[i], nullptr);
    }

    close(shared.pipefd[0]);

    cout << "\nРезультат множення многочленів:\n";
    printPolynomial(shared.result, "C");

    cout << "\nКоефіцієнти результату:\n";
    for (int i = 0; i < static_cast<int>(shared.result.size()); ++i) {
        cout << "c[" << i << "] = " << shared.result[i] << endl;
    }

    pthread_mutex_destroy(&shared.readMutex);
    pthread_mutex_destroy(&shared.resultMutex);

    sem_close(shared.startSemaphore);
    sem_unlink(shared.semaphoreName.c_str());

    return 0;
}
