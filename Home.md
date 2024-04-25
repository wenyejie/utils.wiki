export interface IPublishSubscribeOptions {
  cache: boolean;
}

export enum PublishSubscribeType {
  ON = 'on',
  ONCE = 'once'
}

const PublishSubscribeDefaultOptions: IPublishSubscribeOptions = {
  cache: false, // 缓存一个结果
};

export interface IPublishSubscribeOnDefaultOptions {
  type: PublishSubscribeType,
  immediate: boolean
}

export type PublishSubscribeCallback = (...args: any[]) => any

export interface PublishSubscribeQueuesItem {
  type: PublishSubscribeType,
  callback: PublishSubscribeCallback
}

export interface IPublishSubscribeMessageItem {
  queues: PublishSubscribeQueuesItem[],
  result?: any
}


// 监听
const PublishSubscribeOnDefaultOptions: IPublishSubscribeOnDefaultOptions = {
  type: PublishSubscribeType.ON, // 类型
  immediate: false, // 是否立即执行
};

class PublishSubscribe {
  #messages: Map<string, IPublishSubscribeMessageItem> = new Map();
  #options: Partial<IPublishSubscribeOptions> = {};

  constructor(options?: Partial<IPublishSubscribeOptions>) {
    this.#options = Object.assign({ ...PublishSubscribeDefaultOptions }, options);
  }

  /**
   * 监听事件
   * @param name 事件名称
   * @param callback 事件回调
   * @param options 事件选项
   */
  on(name: string, callback: PublishSubscribeCallback, options?: Partial<IPublishSubscribeOnDefaultOptions>) {
    const {
      type,
      immediate
    } = Object.assign({ ...PublishSubscribeOnDefaultOptions }, options);
    if (!this.#messages.has(name)) {
      this.#messages.set(name, { queues: [] });
    }
    const message = <IPublishSubscribeMessageItem>this.#messages.get(name);

    const { result, queues } = message;

    if (queues.find(item => item.callback === callback)) {
      console.log(`The callback ${ callback } already exists under ${ name }`);
      return;
    }

    queues.push({
      type,
      callback
    });

    if (immediate && Object.hasOwn(message, 'result')) {
      callback(...result);
    }
  }

  off(name: string, callback: PublishSubscribeCallback) {
    if (!this.#messages.has(name)) {
      return;
    }
    if (callback === null) {
      this.#messages.delete(name);
      return;
    }
    const message = <IPublishSubscribeMessageItem>this.#messages.get(name);

    message.result = message.queues.filter(item => item.callback !== callback);
  }

  once(name: string, callback:PublishSubscribeCallback) {
    this.on(name, callback, { type: PublishSubscribeType.ONCE });
  }

  emit(name: string, ...args: any[]) {

    const message = this.#messages.get(name) ?? { result: null, queues: [] };
    const { queues } = message;
    if (queues.length <= 0) {
      console.warn('No callback for this event `name`:', name);
      return;
    }

    if (this.#options.cache) {
      message.result = args;
    }

    queues.forEach(({ callback }) => callback(...args));
    message.queues = queues.filter(({ type }) => type !== 'once');
    this.#messages.set(name, message);
  }

  trigger = this.emit;

}

export default PublishSubscribe;